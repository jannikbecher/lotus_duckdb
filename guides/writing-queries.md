# Writing queries

Use one SELECT, optionally with WITH, and double-quote identifiers. Qualify
tables outside the default `main` schema. Bind values separately. Duckdbex
needs a type it can infer from the query. Cast standalone parameters, for
example `SELECT $1::VARCHAR AS label`. Use numbered parameters when composing
a statement with Lotus filters and pagination.

```elixir
Lotus.run_statement(
  "SELECT name FROM main.people WHERE age >= $1 ORDER BY name",
  [18],
  repo: "reports"
)
```

Lotus variable templates use `{{name}}` and lists use `IN ({{ids}})`.
The adapter numbers placeholders after existing values. Lotus filters and
sorts operate on projected columns. Specify a stable sort for paging. Exact
counts run a second query over the filtered result before LIMIT and OFFSET.

The schema browser includes tables and optionally views. It reports native
type names, defaults, nullability, comments and primary keys. The adapter maps
integer widths, decimals, floating point, booleans, dates, times, timestamps,
UUID, JSON, blobs, enums and lists to Lotus types. Unknown types map to text.
Top-level huge integers, decimals and common date/time tuples are decoded to
Elixir values. Nested values retain Duckdbex representations. Cast complex
values to VARCHAR when exporting them as text.
