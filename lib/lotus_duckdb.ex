defmodule Lotus.DuckDB do
  @moduledoc """
  Starts a locked-down local Quack server and an Ecto repo under one supervisor.
  Configure the repo with a loopback URI such as `http://127.0.0.1:9494`.
  Only application code should supply the database, file grants and startup SQL.
  """
  use Supervisor

  def start_link(opts), do: Supervisor.start_link(__MODULE__, opts)

  def child_spec(opts) do
    %{
      id: Keyword.fetch!(opts, :repo),
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @impl true
  def init(opts) do
    opts = Keyword.validate!(opts, [:repo, :database, :allowed_paths, :init, :duckdb])
    repo = Keyword.fetch!(opts, :repo)
    uri = Keyword.fetch!(repo.config(), :uri)
    %URI{scheme: "http", host: "127.0.0.1", port: port} = URI.new!(uri)
    endpoint = "quack:127.0.0.1:#{port}"
    token = Base.url_encode64(:crypto.strong_rand_bytes(32))
    database = Keyword.get(opts, :database, ":memory:")
    paths = Enum.map(Keyword.get(opts, :allowed_paths, []), &file!/1)

    {attach, client} =
      if database == ":memory:" do
        {"", []}
      else
        {"ATTACH #{literal(file!(database))} AS lotus_data (READ_ONLY); USE lotus_data;",
         [after_connect: fn conn -> QuackDB.query!(conn, "USE lotus_data") end]}
      end

    # Initialize the secret manager before disabling filesystem access. The
    # Quack extension needs httpfs for crypto even on a loopback endpoint.
    sql = """
    .bail on
    SET allow_persistent_secrets=false;
    SET autoinstall_known_extensions=false;
    LOAD httpfs;
    LOAD quack;
    SELECT count(*) FROM duckdb_secrets();
    #{attach}
    SET allowed_paths=#{literal(paths)};
    SET autoload_known_extensions=false;
    SET enable_external_access=false;
    SET lock_configuration=true;
    #{Enum.map_join(Keyword.get(opts, :init, []), "\n", fn sql -> sql <> ";" end)}
    CALL quack_serve('#{endpoint}', token='#{token}');
    """

    children =
      QuackDB.Server.child_specs(
        server: [
          duckdb: Keyword.get(opts, :duckdb, :managed),
          endpoint: endpoint,
          uri: uri,
          token: token,
          boot_sql: sql
        ],
        client: {repo, client}
      )

    Supervisor.init(children, strategy: :rest_for_one)
  end

  defp file!(path) do
    unless Path.type(path) == :absolute and File.regular?(path),
      do: raise(ArgumentError, "Expected an absolute path to an existing file")

    path
  end

  defp literal(value), do: IO.iodata_to_binary(QuackDB.SQL.literal!(value))
end
