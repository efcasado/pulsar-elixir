defmodule Pulsar.Producer.Compression do
  @moduledoc false

  @type codec :: :none | :lz4 | :zlib | :snappy | :zstd

  @doc """
  Compresses a payload. Only `:zstd` takes a `level`.
  """
  @spec compress(binary(), codec(), integer() | nil) :: binary()
  def compress(payload, :none, _level), do: payload
  def compress(payload, :zlib, _level), do: :zlib.compress(payload)
  def compress(payload, :lz4, _level), do: NimbleLZ4.compress(payload)

  def compress(payload, :snappy, _level) do
    {:ok, compressed} = :snappyer.compress(payload)
    compressed
  end

  # OTP 28 cannot compress empty input. This is a complete empty zstd frame.
  def compress(<<>>, :zstd, _level), do: <<0xFD2FB528::little-32, 0x20, 0, 1::little-24>>

  def compress(payload, :zstd, level) do
    payload |> :zstd.compress(%{compressionLevel: level}) |> IO.iodata_to_binary()
  end
end
