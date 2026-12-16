defmodule Lotus.DuckDB.SourceTest do
  use ExUnit.Case, async: true
  alias Lotus.Query.{Statement, Filter, Sort}
  alias Lotus.Source.Adapters.DuckDB, as: DB

  setup do
    %{state: Lotus.Source.get_source!("duckdb").state}
  end

  test "Lotus resolves and runs the QuackDB repo" do
    assert {:ok, %{rows: [["Alice"]]}} =
             Lotus.run_statement("SELECT name FROM people WHERE id=?", [1], repo: "duckdb")

    assert Lotus.cancellable?("duckdb")
  end

  test "schemas, views, keys, defaults and nullability", %{state: s} do
    assert {:ok, ["analytics", "main"]} = DB.list_schemas(s)
    assert {:ok, [{"main", "people"}]} = DB.list_tables(s, [], [])

    assert {:ok, [{"analytics", "adults"}]} =
             DB.list_tables(s, ["analytics"], include_views: true)

    assert {:ok, "analytics"} = DB.resolve_table_namespace(s, "adults", ["main", "analytics"])

    assert {:ok,
            [
              %{primary_key: true, type: "INTEGER"},
              %{nullable: false},
              %{default: "20", nullable: true}
            ]} = DB.describe_table(s, nil, "people")

    assert {:ok, []} = DB.describe_table(s, nil, "people' OR true --")
  end

  test "composes list binding, filters, sorts and exact pagination", %{state: s} do
    stmt = Statement.new("SELECT * FROM people WHERE id IN ({{ids}});")
    assert {:ok, stmt} = DB.substitute_list_variable(s, stmt, "ids", [1, 2, 3], :integer)
    filtered = DB.apply_filters(s, stmt, [%Filter{column: "age", op: :gte, value: 30}])
    sorted = DB.apply_sorts(s, filtered, [%Sort{column: "age", direction: :desc}])
    page = DB.apply_pagination(s, sorted, limit: 1, offset: 1, count: :exact)
    assert {:ok, %{rows: [[1, "Alice", 30]]}} = DB.execute_query(s, page.body, page.params, [])
    count = page.meta.count_spec
    assert {:ok, %{rows: [[2]]}} = DB.execute_query(s, count.query, count.params, [])
  end

  test "rejects effects even when read_only is overridden", %{state: s} do
    for sql <- [
          "DELETE FROM people",
          "WITH x AS (SELECT 1) UPDATE people SET age=0",
          "SELECT 1; DROP TABLE people",
          "ATTACH '/tmp/new.db'",
          "SET enable_external_access=true",
          "COPY people TO '/tmp/blocked.csv'",
          "INSTALL httpfs",
          "LOAD httpfs",
          "SELECT * FROM read_text('/etc/passwd')",
          "SELECT * FROM 'https://example.invalid/a.parquet'",
          "SELECT * FROM query('SELECT 1')",
          "SELECT nextval('x')",
          "SELECT * FROM read_csv_auto(?)"
        ] do
      assert {:error, _} = DB.execute_query(s, sql, [], read_only: false)
    end

    assert {:ok, %{rows: [[3]]}} = DB.execute_query(s, "SELECT count(*) FROM people", [], [])
    assert {:ok, %{rows: [["; DROP"]]}} = DB.execute_query(s, "SELECT '; DROP'; -- ok", [], [])
  end

  test "preflight sees nested tables and validates without running", %{state: s} do
    stmt = Statement.new("SELECT * FROM people WHERE id IN (SELECT id FROM analytics.adults)")
    assert {:ok, set} = DB.extract_accessed_resources(s, stmt)
    assert set == MapSet.new([{"main", "people"}, {"analytics", "adults"}])
    assert {:ok, plan} = DB.query_plan(s, stmt, [])
    assert plan =~ "people"

    assert :ok =
             DB.validate_statement(s, Statement.new("SELECT * FROM people WHERE id={{id}}"), [])

    assert {:error, _} = DB.validate_statement(s, Statement.new("SELECT missing FROM people"), [])
  end

  test "independent transactions overlap and clean up", %{state: s} do
    parent = self()

    tasks =
      for i <- 1..4 do
        Task.async(fn ->
          DB.transaction(
            s,
            fn _ ->
              send(parent, {:ready, self()})

              receive do
                :run -> DB.execute_query(s, "SELECT id FROM people WHERE id=?", [i], [])
              end
            end,
            []
          )
        end)
      end

    for _ <- tasks, do: assert_receive({:ready, _}, 2000)
    for task <- tasks, do: send(task.pid, :run)

    assert Enum.map(tasks, &Task.await/1) |> Enum.map(fn {:ok, {:ok, r}} -> r.rows end) == [
             [[1]],
             [[2]],
             [[3]],
             []
           ]

    assert :ok = DB.health_check(s)
  end

  @tag :tmp_dir
  test "persistent Parquet view needs the exact file grant", %{tmp_dir: dir} do
    file = Path.join(dir, "data.parquet")
    path = Path.join(dir, "report.duckdb")
    alias Lotus.DuckDB.Test.FileRepo

    sql =
      "COPY (SELECT 42 AS n) TO '#{file}' (FORMAT PARQUET); CREATE VIEW report AS SELECT * FROM read_parquet('#{file}')"

    {_, 0} =
      System.cmd(QuackDB.Binary.path!(), ["-init", "/dev/null", path, "-c", sql],
        stderr_to_stdout: true
      )

    for paths <- [[], [file]] do
      start_supervised!({Lotus.DuckDB, repo: FileRepo, database: path, allowed_paths: paths})
      assert :ok = DB.health_check(FileRepo)
      result = DB.execute_query(FileRepo, "SELECT * FROM report", [], [])

      if paths == [] do
        assert {:error, message} = result
        assert message =~ "disabled"
      else
        assert {:ok, %{rows: [[42]]}} = result
        assert {:ok, [{"main", "report"}]} = DB.list_tables(FileRepo, [], include_views: true)
      end

      assert :ok = stop_supervised(FileRepo)
    end
  end

  test "Lotus cancels a running query and the pool stays usable" do
    parent = self()

    task =
      Task.async(fn ->
        Lotus.run_statement("SELECT sum(sqrt(i)) FROM range(1000000000) t(i)", [],
          repo: "duckdb",
          on_cancel_token: &send(parent, {:token, &1}),
          timeout: 10000
        )
      end)

    assert_receive {:token, token}, 3000
    Process.sleep(100)
    assert :ok = Lotus.cancel(token)
    assert {:error, "The query was cancelled."} = Task.await(task, 3000)
    assert {:ok, %{rows: [[1]]}} = Lotus.run_statement("SELECT 1", [], repo: "duckdb")
  end

  test "DuckDB itself rejects writes on a checked out transaction", %{state: repo} do
    assert {:ok, {:error, error}} =
             DB.transaction(
               repo,
               fn _ ->
                 QuackDB.query(
                   Lotus.DuckDB.Database.current(repo),
                   "INSERT INTO people VALUES (4,'Eve',21)"
                 )
               end,
               read_only: false
             )

    assert Exception.message(error) =~ "read-only"
    assert {:ok, %{rows: [[3]]}} = DB.execute_query(repo, "SELECT count(*) FROM people", [], [])
  end

  test "the server blocks files, remote URLs, and changes to locked settings", %{state: repo} do
    for target <- [Path.expand("mix.exs"), "https://example.invalid/a.parquet"] do
      assert {:error, e} = repo.query("SELECT * FROM read_text(?)", [target])
      assert Exception.message(e) =~ "disabled"
    end

    assert {:error, error} = repo.query("SET enable_external_access=true")
    assert Exception.message(error) =~ "locked"
  end

  test "Lotus streams a projected query in bounded chunks" do
    adapter = Lotus.Source.get_source!("duckdb")

    assert {:ok, [[[1], [2]], [[3]]]} =
             Lotus.Runner.stream(
               adapter,
               Statement.new("SELECT id FROM people ORDER BY id"),
               [chunk_size: 2],
               fn chunks -> Enum.map(chunks, & &1.rows) end
             )
  end

  test "reports catalog estimates and only claims QuackDB repositories", %{state: repo} do
    assert DB.can_handle?(repo)
    refute DB.can_handle?(String)
    assert {:ok, %{{"main", "people"} => 3}} = DB.table_row_estimates(repo, ["main"])
    assert {:error, _} = DB.cancel_handle(repo)
    assert {:error, _} = DB.cancel(repo, {"http://example.invalid", "id"})
  end
end
