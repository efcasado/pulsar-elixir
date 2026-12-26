defmodule Pulsar.Producer.Compression do
  @moduledoc false

  @type codec :: :none | :lz4 | :zlib | :snappy | :zstd

  @doc """
  Compresses a payload, which `:none` returns as it is. Only `:zstd` takes a `level`.
  """
  @spec compress(iodata(), codec(), integer() | nil) :: iodata()
  def compress(payload, :none, _level), do: payload
  def compress(payload, codec, level), do: payload |> IO.iodata_to_binary() |> compress_binary(codec, level)

  defp compress_binary(payload, :zlib, _level), do: :zlib.compress(payload)
  defp compress_binary(payload, :lz4, _level), do: NimbleLZ4.compress(payload)

  defp compress_binary(payload, :snappy, _level) do
    {:ok, compressed} = :snappyer.compress(payload)
    compressed
  end

  # OTP 28 cannot compress empty input. This is a complete empty zstd frame.
  defp compress_binary(<<>>, :zstd, _level), do: <<0xFD2FB528::little-32, 0x20, 0, 1::little-24>>

  defp compress_binary(payload, :zstd, level) do
    payload |> :zstd.compress(%{compressionLevel: level}) |> IO.iodata_to_binary()
  end
end
