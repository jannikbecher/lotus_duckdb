# Operation and security

Lotus supervises one database owner per configured source. The owner opens
the database and hands each caller a separate connection. Queries run in the
caller, so independent transactions can overlap. A transaction pins its
connection to the calling process and rolls back on exit. The supervisor
closes the database on shutdown. Use Lotus source reconciliation after
changing configuration. An offline health check opens a temporary database
and runs initialization, so keep initialization repeatable.

The adapter asks DuckDB to parse SQL with json_serialize_sql. It accepts a
single SELECT and checks nested relations and function calls. Preflight
reports referenced tables and views to Lotus. It treats a configured view as
a published relation. Review its definition and all macros in the catalog.
Use trusted database files and grant readers access only to sources whose
contents they may query. Catalog introspection and SQL visibility checks
are not an operating system sandbox.

Persistent files open in READ_ONLY mode. Query execution uses a read-only
transaction even when a caller passes read_only: false. DuckDB's external
access and automatic extension installation and loading are disabled, then
the configuration is locked. The default file allowlist is empty. Grant
only exact, administrator-controlled local files and protect their parent
directories against replacement. A grant applies to the whole source.
Publish Parquet through a view. Direct file readers and dynamic query table
functions are denied. Network URLs are unsupported. Database paths and
initialization SQL belong in trusted application configuration, so the
adapter does not expose a connection form or accept per-query session settings.

Duckdbex 0.7.1 has no native interrupt function. Lotus therefore reports
this source as non-cancellable. A caller timeout cannot guarantee that native
work has stopped. Use process-level resource limits for untrusted workloads.
Streaming fetches driver chunks on demand inside the Lotus transaction and
splits them at the requested row limit. DuckDB may materialize the result
internally. Consume streams before the transaction returns.
