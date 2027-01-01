defmodule Pulsar.Protocol.MetadataTest do
  use ExUnit.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Metadata

  @required %Binary.MessageMetadata{producer_name: "producer", sequence_id: 1, publish_time: 2}

  describe "encode/1" do
    test "writes each field, its default included, as protobuf decodes it" do
      for {_tag, %{repeated?: false} = field} <- Binary.MessageMetadata.__message_props__().field_props,
          value <- values(field.type) do
        encoded = Metadata.encode([{field.name_atom, value}])

        assert encoded != <<>>
        assert decode(encoded) == Map.put(@required, field.name_atom, value)
      end
    end

    test "leaves out the fields that are nil" do
      assert Metadata.encode(partition_key: nil, ordering_key: "k", schema_version: nil) ==
               Metadata.encode(ordering_key: "k")
    end
  end

  test "writes an entry's metadata as protobuf decodes it" do
    for {compression, type} <- [none: :NONE, lz4: :LZ4, zlib: :ZLIB, zstd: :ZSTD, snappy: :SNAPPY],
        version <- [nil, "", <<255>>],
        number <- [0, 127, 128, 0xFFFFFFFF] do
      entry = %{
        producer_name: "p",
        sequence_id: number,
        publish_time: number,
        uncompressed_size: number,
        compression: compression,
        schema_version: version
      }

      assert entry |> Metadata.encode_entry(Metadata.encode(partition_key: "key")) |> decode() ==
               %Binary.MessageMetadata{
                 producer_name: "p",
                 sequence_id: number,
                 publish_time: number,
                 uncompressed_size: number,
                 compression: type,
                 schema_version: version,
                 partition_key: "key"
               }
    end
  end

  defp decode(encoded), do: Binary.MessageMetadata.decode(Binary.MessageMetadata.encode(@required) <> encoded)

  defp values(:string), do: ["", "é", String.duplicate("s", 128)]
  defp values(:bytes), do: ["", <<255>>, :binary.copy("b", 128)]
  defp values(:bool), do: [false, true]
  defp values({:enum, module}), do: Map.keys(module.mapping())
  defp values(:int32), do: [-0x80000000, -1 | numbers_below(2 ** 31)]
  defp values(:int64), do: [-0x8000000000000000, -1 | numbers_below(2 ** 63)]
  defp values(:uint32), do: numbers_below(2 ** 32)
  defp values(:uint64), do: numbers_below(2 ** 64)

  # The largest, and those on either side of where a varint takes another byte.
  defp numbers_below(limit), do: [0, limit - 1 | for(bits <- 7..63//7, n <- [2 ** bits - 1, 2 ** bits], n < limit, do: n)]
end
