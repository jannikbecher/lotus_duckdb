defmodule Lotus.Source.Adapters.Ecto.Dialects.DuckDB do
  @moduledoc "DuckDB SQL dialect for QuackDB repositories."
  @behaviour Lotus.Source.Adapters.Ecto.Dialect
  alias Lotus.DuckDB.{Database, SQL}
  alias Lotus.Source.Adapters.Ecto.Dialects.Default

  @impl true
  def ecto_adapter, do: Ecto.Adapters.QuackDB

  @impl true
  def source_type, do: :duckdb

  @impl true
  def supports_feature?(feature),
    do: feature in [:schema_hierarchy, :arrays, :json, :dynamic_options]

  @impl true
  defdelegate execute_in_transaction(repo, fun, opts), to: Database, as: :transaction

  @impl true
  defdelegate format_error(error), to: Default

  @impl true
  defdelegate quote_identifier(id), to: Default

  @impl true
  defdelegate apply_filters(stmt, filters), to: Default

  @impl true
  defdelegate apply_sorts(stmt, sorts), to: Default

  @impl true
  defdelegate supported_filter_operators(), to: Default

  @impl true
  defdelegate limit_offset_placeholders(l, o), to: Default

  @impl true
  defdelegate param_placeholder(idx, name, type), to: Default

  @impl true
  def limit_query(stmt, n) when is_integer(n) and n > 0 do
    Default.limit_query(
      %{stmt | body: Lotus.SQL.Sanitizer.strip_trailing_semicolon(stmt.body)},
      n
    )
  end

  @impl true
  def transform_statement(stmt), do: stmt

  @impl true
  def db_type_to_lotus_type(type), do: SQL.type(type)

  @impl true
  def needs_preflight?(_), do: true

  @impl true
  def list_schemas(repo) do
    Database.rows(
      repo,
      "SELECT schema_name FROM duckdb_schemas() WHERE database_name=current_database() ORDER BY 1",
      []
    )
    |> List.flatten()
  end

  @impl true
  def list_tables(repo, schemas, views?) do
    sql =
      "SELECT table_schema,table_name FROM information_schema.tables WHERE table_catalog=current_database() AND (table_type='BASE TABLE' OR ?) ORDER BY 1,2"

    for [schema, name] <- Database.rows(repo, sql, [views?]),
        schemas == [] or schema in schemas,
        do: {schema, name}
  end

  @impl true
  def table_row_estimates(repo, schemas) do
    sql =
      "SELECT schema_name,table_name,estimated_size FROM duckdb_tables() WHERE database_name=current_database()"

    for [schema, name, n] <- Database.rows(repo, sql, []),
        schemas == [] or schema in schemas,
        into: %{},
        do: {{schema, name}, n}
  end

  @impl true
  def describe_table(repo, schema, table) do
    sql = """
    SELECT column_name,data_type,is_nullable,column_default,comment,EXISTS(
      SELECT 1 FROM duckdb_constraints() k WHERE k.database_name=c.database_name
      AND k.schema_name=c.schema_name AND k.table_name=c.table_name
      AND k.constraint_type='PRIMARY KEY' AND list_contains(k.constraint_column_names,c.column_name))
    FROM duckdb_columns() c WHERE database_name=current_database()
    AND schema_name=? AND table_name=? ORDER BY column_index
    """

    for [name, type, nullable, default, comment, pk] <-
          Database.rows(repo, sql, [schema || "main", table]) do
      %{
        name: name,
        type: type,
        nullable: nullable,
        default: default,
        comment: comment,
        primary_key: pk
      }
    end
  end

  @impl true
  def resolve_table_namespace(repo, table, schemas) do
    tables = list_tables(repo, schemas, true)
    Enum.find(schemas, &({&1, table} in tables))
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
  def hierarchy_label(), do: "Schemas"

  @impl true
  def extract_accessed_resources(repo, stmt) do
    with {:ok, _, refs} <- SQL.analyze(repo, stmt.body, stmt.params) do
      canonical_relations(repo, MapSet.to_list(refs))
    end
  rescue
    e -> {:error, Exception.message(e)}
  end

  defp canonical_relations(_, []), do: {:ok, MapSet.new()}

  # DuckDB resolves even quoted identifiers without regard to ASCII case.
  # Use catalog spelling for Lotus's case-sensitive visibility policies.
  defp canonical_relations(repo, refs) do
    tables = list_tables(repo, [], true)
    names = Map.new(tables, &{fold_name(&1), &1})
    {:ok, MapSet.new(refs, &Map.get(names, fold_name(&1), &1))}
  end

  defp fold_name({schema, table}),
    do: {String.downcase(schema, :ascii), String.downcase(table, :ascii)}

  @impl true
  def query_plan(repo, stmt, opts) do
    case Database.transaction(
           repo,
           fn ->
             with {:ok, sql, _} <- SQL.analyze(repo, stmt.body, stmt.params) do
               {:ok,
                Database.rows(repo, "EXPLAIN " <> sql, []) |> Enum.map_join("\n", &List.last/1)}
             end
           end,
           opts
         ) do
      {:ok, result} -> result
      error -> error
    end
  end

  @impl true
  def query_language(), do: "sql:duckdb"

  @impl true
  def editor_config(),
    do: %{
      language: query_language(),
      keywords: ~w(SELECT FROM WHERE GROUP BY ORDER LIMIT WITH QUALIFY),
      types: ~w(INTEGER DOUBLE VARCHAR BOOLEAN DATE TIMESTAMP JSON),
      functions: [%{name: "date_trunc", args: "part, timestamp", detail: "Truncate a timestamp"}],
      context_boundaries: ~w(SELECT FROM WHERE GROUP ORDER)
    }

  @impl true
  def example_query(t, schema),
    do:
      "SELECT * FROM " <>
        Enum.map_join(List.wrap(schema) ++ [t], ".", &quote_identifier/1) <> " LIMIT 100"

  @impl true
  def ai_context(),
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
