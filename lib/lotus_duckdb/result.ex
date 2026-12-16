defmodule Lotus.DuckDB.Result do
  @moduledoc false
  alias Lotus.DuckDB.Database

  # Duckdbex exposes column names but no result types. DATE and DECIMAL
  # both arrive as triples, so ask the binder before decoding tuples.
  def read(conn, sql, params) do
    with {:ok, result} <- Database.query(conn, sql, params) do
      if Enum.any?(result.rows, fn row -> Enum.any?(row, &is_tuple/1) end) do
        with {:ok, types} <- types(conn, sql, params),
             do: {:ok, %{result | rows: decode(result.rows, types)}}
      else
        {:ok, result}
      end
    end
  end

  defp types(conn, sql, params) do
    with {:ok, %{rows: rows}} <- Database.query(conn, "DESCRIBE " <> sql, params),
         do: {:ok, Enum.map(rows, &Enum.at(&1, 1))}
  end

  def stream(conn, sql, params, max_rows) do
    with {:ok, types} <- types(conn, sql, params) do
      # Delay allocation until enumeration. A consumer can decline the stream.
      start = fn ->
        case Duckdbex.query(conn, sql, params) do
          {:ok, result} -> {result, Duckdbex.columns(result), :first}
          {:error, reason} -> raise to_string(reason)
        end
      end

      stream =
        Stream.resource(
          start,
          fn
            {_, _, :done} = state ->
              {:halt, state}

            {result, columns, phase} ->
              case Duckdbex.fetch_chunk(result) do
                [] when phase == :first ->
                  {[%{columns: columns, rows: []}], {result, columns, :done}}

                [] ->
                  {:halt, {result, columns, :done}}

                {:error, reason} ->
                  raise to_string(reason)

                rows ->
                  chunks =
                    rows
                    |> decode(types)
                    |> Enum.chunk_every(max_rows)
                    |> Enum.map(&%{columns: columns, rows: &1})

                  {chunks, {result, columns, :more}}
              end
          end,
          fn {result, _, _} -> Duckdbex.release(result) end
        )

      {:ok, stream}
    end
  end

  defp decode(rows, types),
    do: Enum.map(rows, &Enum.zip_with(&1, types, fn v, t -> value(v, t) end))

  defp value(nil, _), do: nil

  defp value({hi, lo}, type) when type in ["HUGEINT", "UHUGEINT"],
    do: hi * 18_446_744_073_709_551_616 + lo

  defp value({{lo, hi}, width, scale}, "DECIMAL" <> _ = type),
    do: value({value({hi, lo}, "HUGEINT"), width, scale}, type)

  defp value({n, _, scale}, "DECIMAL" <> _),
    do: Decimal.new(if(n < 0, do: -1, else: 1), abs(n), -scale)

  defp value({_, _, _} = date, "DATE"), do: Date.from_erl!(date)
  defp value({h, m, s, us}, "TIME"), do: Time.new!(h, m, s, {us, 6})

  defp value({date, {h, m, s, f}}, "TIMESTAMP" <> suffix) do
    us =
      case suffix do
        "_NS" -> div(f, 1000)
        "_MS" -> f * 1000
        _ -> f
      end

    dt = NaiveDateTime.from_erl!({date, {h, m, s}}, {us, 6})
    if suffix == " WITH TIME ZONE", do: DateTime.from_naive!(dt, "Etc/UTC"), else: dt
  end

  defp value(other, _), do: other
end
