defmodule Pulsar.Protocol.Binary.Pulsar.Proto do
  @moduledoc false

  @spec encode(module(), struct()) :: binary()
  def encode(module, message) do
    {encoded, _size} = module.encode!(message)
    IO.iodata_to_binary(encoded)
  end

  @spec decode(module(), binary()) :: struct()
  def decode(module, binary), do: module.decode!(binary)
end
