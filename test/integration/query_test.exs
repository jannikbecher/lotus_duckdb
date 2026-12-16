defmodule Lotus.DuckDB.QueryTest do
  use ExUnit.Case, async: true
  alias Lotus.Source.Adapters.DuckDB, as: DB

  setup do
    %{state: Lotus.Source.get_source!("duckdb").state}
  end

  test "binds values and shares initialized data", %{state: s} do
    assert {:ok, %{rows: [["Bob"]], columns: ["name"], num_rows: 1}} =
             DB.execute_query(s, "SELECT name FROM people WHERE id = ?", [2], [])
  end

  test "typed values retain date, decimal, timestamp and aggregate semantics", %{state: s} do
    sql =
      "SELECT ?::DATE, ?::TIMESTAMP, 12.30::DECIMAL(10,2), sum(age),NULL::BOOLEAN FROM people"

    assert {:ok, %{rows: [[date, ts, price, 90, nil]]}} =
             DB.execute_query(s, sql, [~D[2025-01-02], ~N[2025-01-02 12:00:00.123456]], [])

    assert date == ~D[2025-01-02]
    assert ts == ~N[2025-01-02 12:00:00.123456]
    assert Decimal.equal?(price, Decimal.new("12.30"))
  end

  test "quotes identifiers and keeps parameter text out of SQL", %{state: s} do
    assert DB.quote_identifier(s, ~s(a"b)) == ~s("a""b")
    value = "'; DROP TABLE people; --"
    stmt = Lotus.Query.Statement.new("SELECT {{name}} AS n /* {{name}} */")
    assert {:ok, bound} = DB.substitute_variable(s, stmt, "name", value, :text)
    refute bound.body =~ value
    assert {:ok, %{rows: [[^value]]}} = DB.execute_query(s, bound.body, bound.params, [])
  end

  test "streams bounded chunks and preserves empty columns", %{state: s} do
    assert {:ok, :ok} =
             DB.transaction(
               s,
               fn _ ->
                 for {sql, total} <- [
                       {"SELECT * FROM range(4100)", 4100},
                       {"SELECT * FROM range(0)", 0}
                     ] do
                   assert {:ok, stream} = DB.stream_query(s, sql, [], max_rows: 500)
                   chunks = Enum.to_list(stream)
                   assert hd(chunks).columns == ["range"]
                   assert Enum.all?(chunks, &(length(&1.rows) <= 500))
                   assert Enum.sum(Enum.map(chunks, &length(&1.rows))) == total
                   if total == 0, do: assert(length(chunks) == 1)
                 end

                 :ok
               end,
               []
             )
  end

  test "type mapping", %{state: s} do
    for {type, expected} <- [
          {"UBIGINT", :integer},
          {"DECIMAL(18,2)", :decimal},
          {"VARCHAR", :text},
          {"INTEGER[]", {:array, :integer}},
          {"JSON", :json},
          {"timestamp with time zone", :datetime},
          {"uuid", :uuid},
          {"BLOB", :binary}
        ] do
      assert DB.db_type_to_lotus_type(s, type) == expected
    end
  end

  test "early stream halt leaves the transaction usable", %{state: s} do
    assert {:ok, {:ok, %{rows: [[1]]}}} =
             DB.transaction(
               s,
               fn _ ->
                 {:ok, stream} =
                   DB.stream_query(s, "SELECT * FROM range(10000)", [], max_rows: 10)

                 assert [%{rows: rows}] = Enum.take(stream, 1)
                 assert length(rows) == 10
                 DB.execute_query(s, "SELECT 1", [], [])
               end,
               []
             )
  end

  test "preflight tracks scoped CTEs instead of treating aliases as tables", %{state: s} do
    stmt =
      Lotus.Query.Statement.new(
        "WITH people AS (SELECT * FROM people), x AS (SELECT * FROM people) SELECT * FROM X"
      )

    assert {:ok, set} = DB.extract_accessed_resources(s, stmt)
    assert set == MapSet.new([{"main", "people"}])
  end

  test "visibility uses catalog spelling even for quoted references", %{state: s} do
    stmt = Lotus.Query.Statement.new(~s(SELECT * FROM "MAIN"."PEOPLE"))
    assert {:ok, set} = DB.extract_accessed_resources(s, stmt)
    assert set == MapSet.new([{"main", "people"}])
  end

  test "text filters match literal wildcards without regard to case", %{state: s} do
    stmt = Lotus.Query.Statement.new("SELECT 'A_B' AS label UNION ALL SELECT 'ACB'")

    query =
      DB.apply_filters(s, stmt, [%Lotus.Query.Filter{column: "label", op: :contains, value: "a_"}])

    assert {:ok, %{rows: [["A_B"]]}} = DB.execute_query(s, query.body, query.params, [])
  end

  test "a failed transaction releases its connection and clears the pin", %{state: s} do
    assert {:error, "failed"} = DB.transaction(s, fn _ -> raise "failed" end, [])
    assert nil == Lotus.DuckDB.Database.current(s)
    assert :ok = DB.health_check(s)
  end

  test "the engine locks external access on every connection", %{state: s} do
    sql =
      "SELECT current_setting('enable_external_access'),current_setting('lock_configuration'),current_setting('autoinstall_known_extensions')"

    assert {:ok, %{rows: [[false, true, false]]}} = DB.execute_query(s, sql, [], [])

    assert {:error, _} =
             Lotus.run_statement(
               "SELECT * FROM read_parquet('https://example.invalid/x.parquet')",
               [],
               repo: "duckdb"
             )
  end

  test "parameter errors fail preflight and quoted question marks stay literal", %{state: repo} do
    stmt = Lotus.Query.Statement.new("SELECT ?", [1, 2])
    assert {:error, msg} = DB.sanitize_query(repo, stmt, [])
    assert is_binary(msg)

    assert {:ok, %{rows: [["?", 42]]}} =
             DB.execute_query(repo, "SELECT '?' AS literal, ? AS n /* ? */", [42], [])
  end
end
