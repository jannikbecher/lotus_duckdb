defmodule Lotus.Source.Adapters.DuckDB do
  @moduledoc """
  Read-only DuckDB sources for Lotus. Register an Ecto repo using
  `Ecto.Adapters.QuackDB` and start it with `Lotus.DuckDB`.
  """
  use Lotus.Source.Adapters.Ecto, dialect: Lotus.Source.Adapters.Ecto.Dialects.DuckDB

  alias Lotus.DuckDB.{Database, SQL}
  alias Lotus.Source.Adapters.Ecto, as: EctoAdapter

  @behaviour Lotus.Source.Adapter.Cancel
  @behaviour Lotus.Source.Adapter.Streaming

  @impl true
  def wrap(name, state), do: %{super(name, state) | read_only: true}

  @impl true
  def health_check(state) do
    with {:ok, :ok} <- transaction(state, fn _ -> :ok end, []), do: :ok
  end

  @impl true
  def sanitize_query(state, stmt, _) do
    EctoAdapter.with_repo(state, fn repo ->
      with {:ok, _, _} <- SQL.analyze(repo, stmt.body, stmt.params), do: :ok
    end)
  end

  @impl true
  def execute_query(state, sql, params, opts) do
    case transaction(
           state,
           fn repo ->
             with {:ok, rendered, _} <- SQL.analyze(repo, sql, params),
                  {:ok, result} <-
                    QuackDB.query(Database.current(repo), rendered, [],
                      timeout: Keyword.get(opts, :timeout, 15_000)
                    ) do
               {:ok, Map.take(result, [:columns, :rows, :num_rows])}
             end
           end,
           opts
         ) do
      {:ok, {:error, error}} -> {:error, format_error(state, error)}
      {:ok, result} -> result
      error -> error
    end
  end

  @impl true
  def stream_query(state, sql, params, opts) do
    EctoAdapter.with_repo(state, fn repo ->
      with %DBConnection{} = conn <- Database.current(repo),
           {:ok, rendered, _} <- SQL.analyze(repo, sql, params) do
        # QuackDB.stream drops empty chunks. Lotus needs the column names
        # even when there are no rows, so consume the underlying cursor.
        stream =
          DBConnection.prepare_stream(
            conn,
            %QuackDB.Query{statement: rendered},
            [],
            Keyword.take(opts, [:max_rows, :timeout])
          )

        chunks =
          Stream.transform(stream, :first, fn
            %{rows: []}, :more -> {[], :more}
            chunk, _ -> {[Map.take(chunk, [:columns, :rows, :num_rows])], :more}
          end)

        {:ok, chunks}
      else
        nil -> {:error, "Consume DuckDB streams inside a transaction"}
        error -> error
      end
    end)
  end

  @impl true
  def cancel_handle(state) do
    EctoAdapter.with_repo(state, fn repo ->
      with %DBConnection{} = conn <- Database.current(repo),
           {:ok, %{connection_id: id}} <- QuackDB.query(conn, "SELECT 1") do
        {:ok, id}
      else
        nil -> {:error, "Cancellation requires an active DuckDB transaction"}
        error -> error
      end
    end)
  end

  @impl true
  def cancel(state, id) when is_binary(id) do
    EctoAdapter.with_repo(state, fn repo ->
      uri = Keyword.fetch!(repo.config(), :uri)
      QuackDB.cancel(uri, id, timeout: Lotus.Runner.Cancel.cancel_timeout())
    end)
  end

  def cancel(_, _), do: {:error, "Invalid DuckDB connection ID"}
end
