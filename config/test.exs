import Config

config :lotus,
  storage_repo: Lotus.DuckDB.Test.StorageRepo,
  source_adapters: [Lotus.Source.Adapters.DuckDB],
  data_sources: %{
    "duckdb" => %{
      adapter: Lotus.Source.Adapters.DuckDB,
      init: [
        "CREATE TABLE people(id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, age INTEGER DEFAULT 20)",
        "INSERT INTO people VALUES (1,'Alice',30),(2,'Bob',25),(3,'Carla',35)",
        "CREATE SCHEMA analytics",
        "CREATE VIEW analytics.adults AS SELECT * FROM people WHERE age >= 30"
      ]
    }
  }
