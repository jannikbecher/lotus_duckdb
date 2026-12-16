{:ok, sup} =
  Lotus.DuckDB.start_link(
    repo: Lotus.DuckDB.Test.Repo,
    init: [
      "CREATE TABLE people(id INTEGER PRIMARY KEY, name VARCHAR NOT NULL, age INTEGER DEFAULT 20)",
      "INSERT INTO people VALUES (1,'Alice',30),(2,'Bob',25),(3,'Carla',35)",
      "CREATE SCHEMA analytics",
      "CREATE VIEW analytics.adults AS SELECT * FROM people WHERE age >= 30"
    ]
  )

ExUnit.start()
ExUnit.after_suite(fn _ -> Supervisor.stop(sup) end)
