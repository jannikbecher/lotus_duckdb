defmodule Lotus.DuckDB.Database do
  @moduledoc false

  # QuackDB's Ecto transaction starts plain BEGIN. DuckDB requires READ ONLY
  # at BEGIN, and Ecto.stream rejects manual transactions. Use the repo's
  # DBConnection pool for both paths and pin the checkout for nested calls.
  def transaction(repo, fun, opts) do
    pool = Ecto.Adapter.lookup_meta(repo.get_dynamic_repo()).pid
    key = {__MODULE__, pool}

    if Process.get(key) do
      {:ok, fun.()}
    else
      DBConnection.run(
        pool,
        fn conn ->
          QuackDB.query!(conn, "BEGIN TRANSACTION READ ONLY")
          Process.put(key, conn)

          try do
            verify_settings!(conn)
            {:ok, fun.()}
          after
            Process.delete(key)
            QuackDB.query!(conn, "ROLLBACK")
          end
        end,
        timeout: Keyword.get(opts, :timeout, 15_000)
      )
    end
  rescue
    e -> {:error, Exception.message(e)}
  end

  def current(repo) do
    pool = Ecto.Adapter.lookup_meta(repo.get_dynamic_repo()).pid
    Process.get({__MODULE__, pool})
  end

  defp verify_settings!(conn) do
    sql =
      "SELECT current_setting('enable_external_access'), current_setting('lock_configuration'), current_setting('autoinstall_known_extensions'), current_setting('autoload_known_extensions')"

    unless QuackDB.query!(conn, sql).rows == [[false, true, false, false]] do
      raise "DuckDB requires locked configuration with external access and automatic extensions disabled"
    end
  end

  def query(repo, sql, params) do
    case current(repo) do
      nil -> repo.query(sql, params)
      conn -> QuackDB.query(conn, sql, params)
    end
  end

  def rows(repo, sql, params) do
    case query(repo, sql, params) do
      {:ok, result} -> result.rows
      {:error, error} -> raise error
    end
  end
end
