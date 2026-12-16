defmodule Lotus.DuckDB.SQL do
  @moduledoc false
  alias Lotus.DuckDB.Database

  # Use DuckDB's own grammar, including nested comments and dollar quoting.
  @parse "SELECT json_serialize_sql($1::VARCHAR, skip_null := true, skip_empty := true)"
  @unsafe ~w(query query_table nextval setseed write_log checkpoint force_checkpoint
    duckdb_secrets which_secret getenv read_blob read_text glob read_csv read_csv_auto
    read_json read_json_auto read_parquet parquet_scan sqlite_scan postgres_scan)

  def analyze(conn, sql) when is_binary(sql) do
    with false <- String.contains?(sql, <<0>>),
         {:ok, %{rows: [[json]]}} <- Database.query(conn, @parse, [sql]),
         %{"error" => false, "statements" => [%{"node" => node}]} <- JSON.decode!(json) do
      {:ok, walk(node, MapSet.new(), MapSet.new())}
    else
      {:error, _} = error -> error
      %{"error_message" => msg} -> {:error, msg}
      _ -> {:error, "Expected one read-only SELECT statement"}
    end
  catch
    {:denied, reason} -> {:error, reason}
  end

  # A CTE is visible in the enclosing SELECT and to subsequent CTEs.
  # Walk each definition before adding its alias, so a same-named table in
  # the definition remains visible to Lotus.
  defp walk(%{"cte_map" => %{"map" => entries}} = node, acc, scope) do
    {acc, scope} =
      Enum.reduce(entries, {acc, scope}, fn %{"key" => name, "value" => definition},
                                            {found, names} ->
        {walk(definition, found, names), MapSet.put(names, name)}
      end)

    walk(Map.delete(node, "cte_map"), acc, scope)
  end

  defp walk(%{"type" => "BASE_TABLE", "table_name" => name} = node, acc, scope) do
    if Map.has_key?(node, "catalog_name") or String.contains?(name, ["/", "\\", ":"]) do
      throw({:denied, "External and catalog-qualified relations are disabled"})
    end

    if not Map.has_key?(node, "schema_name") and MapSet.member?(scope, name) do
      acc
    else
      MapSet.put(acc, {Map.get(node, "schema_name", "main"), name})
    end
  end

  defp walk(
         %{"type" => "TABLE_FUNCTION", "function" => %{"function_name" => name}} = node,
         acc,
         scope
       ) do
    unless String.downcase(name) in ~w(range generate_series unnest repeat generate_subscripts) do
      throw({:denied, "Table function #{name} is disabled. Use a configured view."})
    end

    walk(Map.values(node), acc, scope)
  end

  defp walk(%{"function_name" => name} = node, acc, scope) do
    if String.downcase(name) in @unsafe, do: throw({:denied, "Function #{name} is disabled"})
    walk(Map.values(node), acc, scope)
  end

  defp walk(node, acc, scope) when is_map(node), do: walk(Map.values(node), acc, scope)

  defp walk(nodes, acc, scope) when is_list(nodes),
    do: Enum.reduce(nodes, acc, &walk(&1, &2, scope))

  defp walk(_, acc, _scope), do: acc

  def bind(stmt, name, values, type) do
    alias Lotus.Query.Tokenizer
    profile = Tokenizer.Profile.for_language("sql:postgres")
    tokens = Tokenizer.tokenize(stmt.body, profile)

    suffix =
      case type do
        :date -> "::DATE"
        :time -> "::TIME"
        :datetime -> "::TIMESTAMP"
        :uuid -> "::UUID"
        :decimal -> "::DECIMAL(38,10)"
        :text -> "::VARCHAR"
        :integer -> "::BIGINT"
        :boolean -> "::BOOLEAN"
        t when t in [:number, :float] -> "::DOUBLE"
        _ -> ""
      end

    placeholders =
      values
      |> Enum.with_index(length(stmt.params) + 1)
      |> Enum.map_join(", ", fn {_, i} -> "$#{i}#{suffix}" end)

    case Tokenizer.replace_first_variable(tokens, name, placeholders) do
      {:ok, new} -> {:ok, %{stmt | body: Tokenizer.to_string(new), params: stmt.params ++ values}}
      :error -> {:error, "Missing variable #{name}"}
    end
  end

  def type(db_type) do
    type = String.upcase(db_type)

    cond do
      String.ends_with?(type, "[]") ->
        {:array, type(String.replace_suffix(type, "[]", ""))}

      type in ~w(TINYINT SMALLINT INTEGER BIGINT HUGEINT UTINYINT USMALLINT UINTEGER UBIGINT UHUGEINT INT) ->
        :integer

      type in ~w(REAL FLOAT DOUBLE) ->
        :float

      String.starts_with?(type, ["DECIMAL", "NUMERIC"]) ->
        :decimal

      String.starts_with?(type, "TIMESTAMP") ->
        :datetime

      String.starts_with?(type, "TIME") ->
        :time

      String.starts_with?(type, "ENUM") ->
        :enum

      type == "BOOLEAN" ->
        :boolean

      type == "DATE" ->
        :date

      type == "UUID" ->
        :uuid

      type == "JSON" ->
        :json

      type == "BLOB" ->
        :binary

      true ->
        :text
    end
  end
end
