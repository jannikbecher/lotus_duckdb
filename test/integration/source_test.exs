defmodule Lotus.DuckDB.SourceTest do
  use ExUnit.Case, async: true
  alias Lotus.Query.{Statement, Filter, Sort}
  alias Lotus.Source.Adapters.DuckDB, as: DB

  setup do
    %{state: Lotus.Source.get_source!("duckdb").state}
  end

  test "Lotus resolves and runs the native source" do
    assert {:ok, %{rows: [["Alice"]]}} =
             Lotus.run_statement("SELECT name FROM people WHERE id=$1", [1], repo: "duckdb")

    refute Lotus.cancellable?("duckdb")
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
          "SELECT * FROM read_csv_auto($1)"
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
                :run -> DB.execute_query(s, "SELECT id FROM people WHERE id=$1", [i], [])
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
    {:ok, db} = Duckdbex.open(path)
    {:ok, c} = Duckdbex.connection(db)

    for sql <- [
          "COPY (SELECT 42 AS n) TO '#{file}' (FORMAT PARQUET)",
          "CREATE VIEW report AS SELECT * FROM read_parquet('#{file}')"
        ] do
      {:ok, r} = Duckdbex.query(c, sql)
      Duckdbex.release(r)
    end

    Duckdbex.release(c)
    Duckdbex.release(db)

    for paths <- [[], [file]] do
      s = DB.wrap("file", %{database: path, allowed_paths: paths}).state
      assert :ok = DB.health_check(s)
      start_supervised!({Lotus.DuckDB.Database, s})
      result = DB.execute_query(s, "SELECT * FROM report", [], [])

      if paths == [],
        do: assert({:error, _} = result),
        else: assert({:ok, %{rows: [[42]]}} = result)

      assert :ok = stop_supervised(Lotus.DuckDB.Database)
    end
  end
end
