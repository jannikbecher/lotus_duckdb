import Config

config :lotus_duckdb, Lotus.DuckDB.Test.Repo,
  uri: "http://127.0.0.1:19871",
  pool_size: 6,
  log: false

config :lotus_duckdb, Lotus.DuckDB.Test.FileRepo,
  uri: "http://127.0.0.1:19872",
  pool_size: 2,
  log: false

config :lotus,
  storage_repo: Lotus.DuckDB.Test.StorageRepo,
  source_adapters: [Lotus.Source.Adapters.DuckDB],
  data_sources: %{"duckdb" => Lotus.DuckDB.Test.Repo}
