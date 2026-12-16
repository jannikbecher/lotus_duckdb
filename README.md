# Lotus DuckDB

Query DuckDB from Lotus 2.0 through a [QuackDB](https://github.com/elixir-vibe/quackdb)
Ecto repo. Each local source runs a supervised DuckDB process and a pool of
connections. Lotus queries are read-only and support streaming and cancellation.

## Installation

Use Elixir 1.19 or newer. Add `{:lotus_duckdb, path: "../lotus_duckdb"}` to
your application's dependencies for a sibling checkout. Keep your existing
Lotus metadata storage repo.

Run these commands as the user that will run the application. The setup step
downloads the managed DuckDB CLI and installs the two signed extensions used
at startup. It needs network access once per DuckDB version and platform.

```sh
mix deps.get
mix run --no-start -e '
  Application.ensure_all_started(:quackdb)
  {output, 0} = System.cmd(QuackDB.Binary.path!(),
    ["-init", "/dev/null", "-c", "INSTALL httpfs; INSTALL quack;"])
  IO.write(output)
'
```

For offline deployments, provision DuckDB 2.0 and its matching extensions
before starting the application. Set `QUACKDB_BINARY_PATH` to use your own CLI.

## Configure a source

Define a dedicated Ecto repo.

```elixir
defmodule MyApp.AnalyticsRepo do
  use Ecto.Repo, otp_app: :my_app, adapter: Ecto.Adapters.QuackDB
end
```

Configure one loopback port per server and register the repo with Lotus.

```elixir
config :my_app, MyApp.AnalyticsRepo,
  uri: "http://127.0.0.1:9494",
  pool_size: 4,
  log: false

config :lotus,
  source_adapters: [Lotus.Source.Adapters.DuckDB],
  data_sources: %{"reports" => MyApp.AnalyticsRepo}
```

Add the following child to your application's supervision tree. It starts
both DuckDB and the repo, so omit a separate child for the repo.

```elixir
{Lotus.DuckDB,
 repo: MyApp.AnalyticsRepo,
 init: ["CREATE TABLE numbers AS SELECT range AS n FROM range(100)"]}
```

This example creates an in-memory source. Query it through Lotus.

```elixir
Lotus.run_statement("SELECT n FROM numbers WHERE n = ?", [42], repo: "reports")
Lotus.cancellable?("reports")
```

## Persistent databases and Parquet

Create the database and its views before starting the application. For example,
run the following SQL in the DuckDB CLI against `/srv/reports/warehouse.duckdb`
and close the writer.

```sql
CREATE VIEW orders AS
SELECT * FROM read_parquet('/srv/reports/orders.parquet');
```

Replace the in-memory child with this one.

```elixir
{Lotus.DuckDB,
 repo: MyApp.AnalyticsRepo,
 database: "/srv/reports/warehouse.duckdb",
 allowed_paths: ["/srv/reports/orders.parquet"]}
```

The database opens read-only. Each grant must name an existing file by
absolute path. For an in-memory Parquet view, omit the database and put the
CREATE VIEW statement in `:init` with the same file grant.

See [writing queries](guides/writing-queries.md) and
[operation and security](guides/how-it-works.md).

## Development

After installation run the following in this checkout. Tests use loopback
ports 19871 and 19872 and create temporary database and Parquet fixtures.

```sh
mix format --check-formatted
mix test
MIX_ENV=test mix lotus.adapter.check Lotus.Source.Adapters.DuckDB
```
