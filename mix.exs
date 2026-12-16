defmodule Lotus.DuckDB.MixProject do
  use Mix.Project

  def project do
    [
      app: :lotus_duckdb,
      name: "Lotus DuckDB",
      version: "0.1.0",
      elixir: "~> 1.18",
      start_permanent: Mix.env() == :prod,
      deps: [{:lotus, "~> 2.0.0"}, {:duckdbex, "~> 0.7.1"}],
      description: "Native DuckDB source adapter for Lotus"
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
