# Operation and security

`Lotus.DuckDB` supervises a QuackDB server and an Ecto repo with the
`:rest_for_one` strategy. A server restart recreates the connection pool.
In-memory tables disappear on restart and trusted `:init` statements run
again. A persistent source attaches an existing database as `lotus_data`
with READ_ONLY and selects it on each connection. A random token protects
the local endpoint. The server binds to 127.0.0.1.

The CLI loads preinstalled httpfs for cryptography and quack for the local
protocol. It disables automatic extension installation and loading, sets
exact file grants, disables external access and locks configuration before
running trusted initialization SQL and starting the listener. File grants
apply to the whole source. Protect the files and parent directories against
replacement. Use only trusted database files, startup SQL, macros and views.

The adapter uses Lotus's Ecto dialect callbacks for registration, query
shaping, templates and catalog access. DuckDB's json_serialize_sql parses the
formatted query. The adapter accepts one SELECT, checks nested references
and function calls, and resolves relation names to their catalog spelling
for Lotus visibility policies. A view is a published relation. Review what
it exposes, including columns from underlying tables and Parquet files.

QuackDB starts ordinary Ecto transactions with BEGIN. DuckDB needs READ ONLY
at transaction start, so the adapter checks out a connection from the repo's
DBConnection pool and issues BEGIN TRANSACTION READ ONLY itself. It checks
the server restrictions, keeps nested Lotus calls on that session, and rolls
back before check-in. Streaming uses the same connection and preserves the
column names of empty results. Cancellation sends a Quack request for the
session held by the running Lotus transaction.

Only the Lotus execution path applies statement restrictions and visibility
rules. Direct calls to the Ecto repo are trusted application operations.
Keep the repo and server credentials private. Avoid logging sensitive query
values because the protocol sends formatted SQL. The adapter intentionally
leaves server paths, startup SQL and file grants out of the Lotus connection
form.
