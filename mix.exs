defmodule Lotus.DuckDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :lotus_duckdb,
      name: "Lotus DuckDB",
      version: "0.1.0",
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      elixirc_paths: if(Mix.env() == :test, do: ["lib", "test/support"], else: ["lib"]),
      deps: [
        {:lotus, "~> 2.0.0"},
        {:quackdb, "~> 0.7.0"},
        {:ecto_sql, "~> 3.15"},
        {:db_connection, "~> 2.10"}
      ],
      description: "DuckDB source adapter for Lotus using QuackDB and Ecto"
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
