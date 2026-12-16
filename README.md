# Lotus DuckDB

Run read-only Lotus 2.0 queries against an embedded DuckDB database. The source
uses Duckdbex directly. Lotus still requires its own metadata storage repo.
The adapter adds no Ecto driver or repo.

## Installation

Add the adapter to your application's dependencies. For a sibling checkout use
`{:lotus_duckdb, path: "../lotus_duckdb"}`. Run `mix deps.get`. Duckdbex
downloads a native library on supported platforms.

Keep your existing Lotus storage configuration and add the source.

```elixir
config :lotus,
  source_adapters: [Lotus.Source.Adapters.DuckDB],
  data_sources: %{
    "reports" => %{
      adapter: Lotus.Source.Adapters.DuckDB,
      database: "/srv/reports/warehouse.duckdb",
      allowed_paths: ["/srv/reports/orders.parquet"]
    }
  }
```

The database must already exist. Prepare its tables and views before starting
Lotus and close any writer. For example, create this view in DuckDB.

```sql
CREATE VIEW orders AS
SELECT * FROM read_parquet('/srv/reports/orders.parquet');
```

Query it through Lotus.

```elixir
Lotus.run_statement("SELECT * FROM orders WHERE id = $1", [42], repo: "reports")
```

## In-memory sources

Omitting `:database` selects `":memory:"`. The optional `:init` list contains
trusted SQL run once per source startup after external access is restricted.
Use permanent tables or views so new connections can see them.

```elixir
config :lotus,
  source_adapters: [Lotus.Source.Adapters.DuckDB],
  data_sources: %{
    "demo" => %{
      adapter: Lotus.Source.Adapters.DuckDB,
      init: ["CREATE TABLE numbers AS SELECT range AS n FROM range(100)"]
    }
  }
```

Restarting this source recreates it from scratch. For an in-memory Parquet
view, put the CREATE VIEW statement above in `:init` and grant the same
absolute file path in `:allowed_paths`.

See [query examples](guides/writing-queries.md) and
[operation and security](guides/how-it-works.md).

## Development

Use Elixir 1.18 or newer. From a clean checkout run the following commands.

```sh
mix deps.get
mix format --check-formatted
mix test
MIX_ENV=test mix lotus.adapter.check Lotus.Source.Adapters.DuckDB
```

Tests run embedded DuckDB, create temporary Parquet and database files, and
exercise Lotus's source supervisor and statement pipeline. They do not need a
database server. The test storage repo name satisfies Lotus configuration.
The suite does not use saved queries or metadata persistence.
