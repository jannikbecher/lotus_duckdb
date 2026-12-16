defmodule Lotus.DuckDB.Test.Repo do
  use Ecto.Repo, otp_app: :lotus_duckdb, adapter: Ecto.Adapters.QuackDB
end

defmodule Lotus.DuckDB.Test.FileRepo do
  use Ecto.Repo, otp_app: :lotus_duckdb, adapter: Ecto.Adapters.QuackDB
end
