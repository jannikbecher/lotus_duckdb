defmodule Lotus.Source.Adapters.DuckDB do
  @moduledoc """
  Native, read-only DuckDB sources for Lotus. Configure a source as
  `%{adapter: Lotus.Source.Adapters.DuckDB, database: "/data/report.duckdb"}`.
  See the README for in-memory initialization and Parquet access.
  """
  alias Lotus.Source.Adapter
  alias Lotus.DuckDB.{Database, SQL, Result}
  alias Lotus.SQL.{FilterInjector, SortInjector, Sanitizer, Identifier}
  alias Lotus.Query.{Filter, OptionalClause, Tokenizer}

  @behaviour Adapter
  @behaviour Adapter.Introspection
  @behaviour Adapter.Binding
  @behaviour Adapter.Preflight
  @behaviour Adapter.Shaping
  @behaviour Adapter.Editor
  @behaviour Adapter.Streaming

  @impl true
  def can_handle?(%{adapter: adapter}) when adapter in [__MODULE__, :duckdb], do: true
  def can_handle?(_), do: false

  @impl true
  def wrap(name, entry) do
    db = Map.get(entry, :database, ":memory:")
    paths = Map.get(entry, :allowed_paths, [])

    unless db == ":memory:" or (Path.type(db) == :absolute and File.regular?(db)),
      do: raise(ArgumentError, "Expected an existing absolute DuckDB file")

    unless Enum.all?(paths, &(Path.type(&1) == :absolute and File.regular?(&1))),
      do: raise(ArgumentError, "Expected absolute paths to existing files")

    state = %{name: name, database: db, allowed_paths: paths, init: Map.get(entry, :init, [])}

    Adapter.with_capabilities(%Adapter{
      name: name,
      module: __MODULE__,
      state: state,
      source_type: :duckdb,
      read_only: true
    })
  end

  @impl true
  def source_children(_, state), do: [{Database, state}]
  @impl true
  def health_check(state), do: Database.health(state)
  @impl true
  def disconnect(_), do: :ok
  @impl true
  def source_type(_), do: :duckdb
  @impl true
  def supports_feature?(_, feature),
    do: feature in [:schema_hierarchy, :arrays, :json, :dynamic_options]

  @impl true
  def format_error(_, e) when is_exception(e), do: Exception.message(e)
  def format_error(_, e) when is_binary(e), do: e
  def format_error(_, e), do: inspect(e)

  @impl true
  def transaction(state, fun, _), do: Database.transaction(state, fun)
  @impl true
  def execute_query(state, sql, params, _) do
    case Database.transaction(state, fn _ ->
           Database.checkout(state, fn conn ->
             with {:ok, _} <- SQL.analyze(conn, sql), do: Result.read(conn, sql, encode(params))
           end)
         end) do
      {:ok, result} -> result
      error -> error
    end
  end

  @impl true
  def stream_query(state, sql, params, opts) do
    case Database.current(state) do
      nil ->
        {:error, "Consume DuckDB streams inside a transaction"}

      conn ->
        with {:ok, _} <- SQL.analyze(conn, sql),
             do: Result.stream(conn, sql, encode(params), Keyword.get(opts, :max_rows, 500))
    end
  end

  defp encode(params) when is_list(params), do: Enum.map(params, &encode_value/1)

  defp encode(params) when is_map(params),
    do: Map.new(params, fn {k, v} -> {k, encode_value(v)} end)

  defp encode_value(%mod{} = v) when mod in [Date, Time, DateTime, NaiveDateTime, Decimal],
    do: to_string(v)

  defp encode_value(v), do: v

  @impl true
  def list_schemas(s) do
    with {:ok, rows} <-
           catalog(
             s,
             "SELECT schema_name FROM duckdb_schemas() WHERE database_name=current_database() ORDER BY 1",
             []
           ),
         do: {:ok, List.flatten(rows)}
  end

  @impl true
  def list_tables(s, schemas, opts) do
    sql =
      "SELECT table_schema,table_name FROM information_schema.tables WHERE table_catalog=current_database() AND (table_type='BASE TABLE' OR $1) ORDER BY 1,2"

    with {:ok, rows} <- catalog(s, sql, [Keyword.get(opts, :include_views, false)]) do
      {:ok, for([schema, name] <- rows, schemas == [] or schema in schemas, do: {schema, name})}
    end
  end

  @impl true
  def describe_table(s, schema, table) do
    sql = """
    SELECT column_name,data_type,is_nullable,column_default,comment,EXISTS(
      SELECT 1 FROM duckdb_constraints() k WHERE k.database_name=c.database_name
      AND k.schema_name=c.schema_name AND k.table_name=c.table_name
      AND k.constraint_type='PRIMARY KEY' AND list_contains(k.constraint_column_names,c.column_name))
    FROM duckdb_columns() c WHERE database_name=current_database()
    AND schema_name=$1 AND table_name=$2 ORDER BY column_index
    """

    with {:ok, rows} <- catalog(s, sql, [schema || "main", table]) do
      {:ok,
       for(
         [name, type, nullable, default, comment, pk] <- rows,
         do: %{
           name: name,
           type: type,
           nullable: nullable,
           default: default,
           comment: comment,
           primary_key: pk
         }
       )}
    end
  end

  defp catalog(s, sql, params) do
    with {:ok, result} <- Database.checkout(s, &Database.query(&1, sql, params)),
         do: {:ok, result.rows}
  end

  @impl true
  def resolve_table_namespace(s, table, schemas) do
    with {:ok, tables} <- list_tables(s, schemas, include_views: true),
         do: {:ok, Enum.find(schemas, &({&1, table} in tables))}
  end

  @impl true
  def default_schemas(_), do: ["main"]
  @impl true
  def builtin_schema_denies(_), do: ["information_schema", "pg_catalog"]
  @impl true
  def builtin_denies(_),
    do: [
      {"main", ~r/^(lotus_|schema_migrations$)/i},
      {"information_schema", ~r/.*/},
      {"pg_catalog", ~r/.*/}
    ]

  @impl true
  def hierarchy_label(_), do: "Schemas"
  @impl true
  def parse_qualified_name(_, name), do: {:ok, String.split(name, ".", parts: 2)}
  @impl true
  def validate_identifier(_, kind, value),
    do: Identifier.validate_identifier(value, "#{kind} name")

  @impl true
  def quote_identifier(_, id), do: ~s("#{String.replace(id, "\"", "\"\"")}")
  @impl true
  def apply_filters(s, stmt, filters) do
    {sql, params} =
      FilterInjector.apply(stmt.body, stmt.params, filters, &quote_identifier(s, &1), &"$#{&1}")

    %{stmt | body: sql, params: params}
  end

  @impl true
  def apply_sorts(s, stmt, sorts),
    do: %{stmt | body: SortInjector.apply(stmt.body, sorts, &quote_identifier(s, &1))}

  @impl true
  def supported_filter_operators(_), do: Filter.operators()
  @impl true
  def apply_pagination(_, stmt, opts) do
    n = length(stmt.params)
    base = "(\n#{Sanitizer.strip_trailing_semicolon(stmt.body)}\n) AS t"

    meta =
      if opts[:count] == :exact,
        do:
          Map.put(stmt.meta, :count_spec, %{
            query: "SELECT COUNT(*) FROM " <> base,
            params: stmt.params
          }),
        else: Map.delete(stmt.meta, :count_spec)

    %{
      stmt
      | body: "SELECT * FROM #{base} LIMIT $#{n + 1} OFFSET $#{n + 2}",
        params: stmt.params ++ [Keyword.fetch!(opts, :limit), Keyword.get(opts, :offset, 0)],
        meta: meta
    }
  end

  @impl true
  def limit_query(_, stmt, n) when is_integer(n) and n > 0,
    do: %{
      stmt
      | body:
          "SELECT * FROM (\n#{Sanitizer.strip_trailing_semicolon(stmt.body)}\n) AS t LIMIT #{n}"
    }

  @impl true
  def transform_statement(_, stmt), do: stmt
  @impl true
  def transform_bound_query(_, stmt, _), do: stmt
  @impl true
  def substitute_variable(_, stmt, name, value, type), do: SQL.bind(stmt, name, [value], type)
  @impl true
  def substitute_list_variable(_, stmt, name, values, type),
    do: SQL.bind(stmt, name, values, type)

  @impl true
  def db_type_to_lotus_type(_, type), do: SQL.type(type)

  @impl true
  def needs_preflight?(_, _), do: true
  @impl true
  def extract_accessed_resources(s, stmt) do
    with {:ok, refs} <- Database.checkout(s, &SQL.analyze(&1, stmt.body)) do
      canonical_relations(s, MapSet.to_list(refs))
    end
  end

  defp canonical_relations(_, []), do: {:ok, MapSet.new()}

  # DuckDB resolves even quoted identifiers without regard to ASCII case.
  # Use catalog spelling for Lotus's case-sensitive visibility policies.
  defp canonical_relations(s, refs) do
    with {:ok, tables} <- list_tables(s, [], include_views: true) do
      names = Map.new(tables, &{fold_name(&1), &1})
      {:ok, MapSet.new(refs, &Map.get(names, fold_name(&1), &1))}
    end
  end

  defp fold_name({schema, table}),
    do: {String.downcase(schema, :ascii), String.downcase(table, :ascii)}

  @impl true
  def sanitize_query(s, stmt, _) do
    with {:ok, _} <- Database.checkout(s, &SQL.analyze(&1, stmt.body)), do: :ok
  end

  @impl true
  def prepare_for_analysis(_, stmt) do
    profile = Tokenizer.Profile.for_language("sql:postgres")

    sql =
      stmt.body
      |> OptionalClause.strip_brackets(profile)
      |> Lotus.Variables.neutralize("NULL", profile)

    {:ok, %{stmt | body: sql, params: []}}
  end

  @impl true
  def validate_statement(s, stmt, opts) do
    with {:ok, prepared} <- prepare_for_analysis(s, stmt),
         {:ok, _} <- query_plan(s, prepared, opts),
         do: :ok
  end

  @impl true
  def query_plan(s, stmt, opts) do
    with :ok <- sanitize_query(s, stmt, opts),
         {:ok, rows} <- catalog(s, "EXPLAIN " <> stmt.body, encode(stmt.params)),
         do: {:ok, Enum.map_join(rows, "\n", &List.last/1)}
  end

  @impl true
  def query_language(_), do: "sql:duckdb"
  @impl true
  def editor_config(s),
    do: %{
      language: query_language(s),
      keywords: ~w(SELECT FROM WHERE GROUP BY ORDER LIMIT WITH QUALIFY),
      types: ~w(INTEGER DOUBLE VARCHAR BOOLEAN DATE TIMESTAMP JSON),
      functions: [%{name: "date_trunc", args: "part, timestamp", detail: "Truncate a timestamp"}],
      context_boundaries: ~w(SELECT FROM WHERE GROUP ORDER)
    }

  @impl true
  def example_query(s, t, schema),
    do:
      "SELECT * FROM " <>
        Enum.map_join(List.wrap(schema) ++ [t], ".", &quote_identifier(s, &1)) <> " LIMIT 100"

  @impl true
  def ai_context(_),
    do:
      {:ok,
       %{
         language: "DuckDB SQL",
         example_query: "SELECT count(*) FROM main.events",
         syntax_notes:
           "Use double quotes for identifiers and single quotes for strings. Query configured views for Parquet.",
         error_patterns: []
       }}
end
