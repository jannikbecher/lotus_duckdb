# Writing queries

Use a single SELECT, optionally with WITH. Double-quote identifiers and
qualify tables outside the default `main` schema. Query Parquet through a
configured view. Direct file readers and dynamic SQL functions are blocked.

```elixir
Lotus.run_statement(
  "SELECT name FROM main.people WHERE age >= ? ORDER BY name",
  [18],
  repo: "reports"
)
```

Provide one value per positional `?`. QuackDB formats parameters into
DuckDB SQL literals on the client. The adapter parses the resulting text
and sends that same text for execution. Never build SQL by interpolating
untrusted input. Cast values explicitly when precision or type matters.

Lotus templates use `{{name}}` and lists use `IN ({{ids}})`. Filters and
sorts operate on projected columns. Specify a stable sort for paging. Exact
counts run a second query over the filtered result before LIMIT and OFFSET.

The schema browser includes tables and optionally views. It reports native
type names, defaults, nullability, comments, primary keys and table row
estimates. QuackDB decodes query results, including dates, timestamps,
decimals and large integers.

To cancel from another process, pass an `:on_cancel_token` callback.

```elixir
parent = self()

task = Task.async(fn ->
  Lotus.run_statement("SELECT sum(sqrt(i)) FROM range(1000000000) t(i)", [],
    repo: "reports",
    on_cancel_token: fn token -> send(parent, {:query_token, token}) end
  )
end)

receive do
  {:query_token, token} -> Lotus.cancel(token)
after
  5_000 -> :no_token
end

Task.await(task, 20_000)
```
