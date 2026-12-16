defmodule Lotus.DuckDB.Database do
  @moduledoc false
  use GenServer
  alias Lotus.Source.Registry
  alias Lotus.Source.Adapters.DuckDB

  def start_link(state),
    do: GenServer.start_link(__MODULE__, state, name: Registry.via(DuckDB, state.name))

  @impl true
  def init(state) do
    Process.flag(:trap_exit, true)

    case open(state) do
      {:ok, db} -> {:ok, db}
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl true
  def handle_call(:connect, _, db), do: {:reply, Duckdbex.connection(db), db}

  @impl true
  def terminate(_, db), do: Duckdbex.release(db)

  def health(state) do
    case Registry.whereis(DuckDB, state.name) do
      nil ->
        resource(open(state), fn db ->
          resource(Duckdbex.connection(db), &command(&1, "SELECT 1"))
        end)

      _ ->
        checkout(state, &command(&1, "SELECT 1"))
    end
  end

  def checkout(state, fun) do
    case Process.get({__MODULE__, state.name}) do
      nil ->
        case Registry.whereis(DuckDB, state.name) do
          nil -> {:error, "DuckDB source is offline"}
          pid -> resource(GenServer.call(pid, :connect), fun)
        end

      conn ->
        fun.(conn)
    end
  rescue
    e -> {:error, Exception.message(e)}
  catch
    :exit, {:noproc, _} -> {:error, "DuckDB source stopped"}
  end

  def current(state), do: Process.get({__MODULE__, state.name})

  def transaction(state, fun) do
    key = {__MODULE__, state.name}

    if Process.get(key) do
      {:ok, fun.(state)}
    else
      checkout(state, fn conn ->
        with :ok <- command(conn, "BEGIN TRANSACTION READ ONLY") do
          Process.put(key, conn)

          try do
            {:ok, fun.(state)}
          after
            Process.delete(key)
            Duckdbex.rollback(conn)
          end
        end
      end)
    end
  end

  defp open(state) do
    resource(Duckdbex.create_config(), fn config ->
      mode = if state.database == ":memory:", do: "READ_WRITE", else: "READ_ONLY"

      with :ok <- Duckdbex.set_config_option(config, "access_mode", mode),
           {:ok, db} <- Duckdbex.open(state.database, config) do
        case resource(Duckdbex.connection(db), &configure(&1, state)) do
          :ok ->
            {:ok, db}

          error ->
            Duckdbex.release(db)
            error
        end
      end
    end)
  end

  defp configure(conn, state) do
    paths =
      Enum.map_join(state.allowed_paths, ",", fn p ->
        "'" <> String.replace(p, "'", "''") <> "'"
      end)

    settings = [
      "SET autoinstall_known_extensions=false",
      "SET autoload_known_extensions=false",
      "SET allowed_paths=[#{paths}]",
      "SET enable_external_access=false",
      "SET lock_configuration=true"
    ]

    Enum.reduce_while(settings ++ state.init, :ok, fn sql, _ ->
      case command(conn, sql) do
        :ok -> {:cont, :ok}
        error -> {:halt, error}
      end
    end)
  end

  defp command(conn, sql), do: resource(Duckdbex.query(conn, sql), fn _ -> :ok end)

  def resource({:error, _} = error, _), do: error

  def resource({:ok, ref}, fun) do
    try do
      fun.(ref)
    after
      Duckdbex.release(ref)
    end
  end

  def query(conn, sql, params) do
    resource(Duckdbex.query(conn, sql, params), fn result ->
      with columns when is_list(columns) <- Duckdbex.columns(result),
           rows when is_list(rows) <- Duckdbex.fetch_all(result) do
        {:ok, %{columns: columns, rows: rows, num_rows: length(rows)}}
      end
    end)
  end
end
