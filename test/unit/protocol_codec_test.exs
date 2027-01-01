defmodule Pulsar.Protocol.CodecTest do
  use ExUnit.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Codec

  @varint_boundaries for bits <- 7..63//7, n <- [2 ** bits - 1, 2 ** bits], do: n

  for module <- Codec.messages() do
    describe inspect(module) do
      @describetag message: module

      test "encodes and decodes each field as protobuf does, alone and with every other", %{message: module} do
        for message <- messages(module) do
          encoded = module.encode(message)

          assert Codec.encode(message) == encoded
          assert Codec.decode(encoded, struct(module)) == module.decode(encoded)
        end
      end

      if Enum.any?(module.__message_props__().field_props, fn {_tag, field} -> field.default != nil end) do
        test "encodes a field holding its default as protobuf does", %{message: module} do
          for %{default: default, name_atom: name} <- fields(module), default != nil do
            message = Map.put(required_only(module), name, default)

            assert Codec.encode(message) == module.encode(message)
          end
        end
      end

      test "decodes fields in any order", %{message: module} do
        encoded = module |> messages() |> List.last() |> encode_fields(Enum.reverse(fields(module)))

        assert Codec.decode(encoded, struct(module)) == module.decode(encoded)
      end

      test "keeps the last value of a scalar and every value of a repeated field", %{message: module} do
        for %{embedded?: embedded?, repeated?: repeated?} = field <- fields(module), repeated? or not embedded? do
          [first | _] = values = values(field)
          message = required_only(module)
          twice = for value <- [List.last(values), first], do: encode_fields(%{field.name_atom => value}, [field])
          encoded = module.encode(message) <> IO.iodata_to_binary(twice)

          assert Codec.decode(encoded, struct(module)) == module.decode(encoded)
        end
      end

      test "keeps fields the schema does not know", %{message: module} do
        encoded = module.encode(required_only(module))
        unknown = <<250, 6, 2, "hi", 240, 6, 0xAC, 2, 245, 6, 1::32, 241, 6, 1::64>>
        decoded = Codec.decode(encoded <> unknown, struct(module))

        assert decoded == module.decode(encoded <> unknown)
        assert length(decoded.__unknown_fields__) == 4
        assert Codec.encode(decoded) == module.encode(decoded)
      end

      test "raises when a required field is missing", %{message: module} do
        for %{required?: true, name_atom: name} <- fields(module) do
          incomplete = module |> required_only() |> Map.put(name, nil)

          assert_raise Protobuf.EncodeError, fn -> Codec.encode(incomplete) end

          encoded = encode_fields(required_only(module), Enum.reject(fields(module), &(&1.name_atom == name)))
          assert_raise Protobuf.DecodeError, fn -> Codec.decode(encoded, struct(module)) end
        end
      end

      test "never decodes truncated or altered bytes differently from protobuf", %{message: module} do
        encoded = module.encode(List.last(messages(module)))

        for position <- 0..(byte_size(encoded) - 1), damage <- [:truncate, 0x00, 0x7F, 0x80, 0xFF] do
          <<before::bytes-size(^position), _byte, rest::binary>> = encoded
          damaged = if damage == :truncate, do: before, else: <<before::binary, damage, rest::binary>>

          case {try_decode(fn -> Codec.decode(damaged, struct(module)) end), try_decode(fn -> module.decode(damaged) end)} do
            {{:ok, decoded}, protobuf} -> assert {:ok, decoded} == protobuf
            {{:error, "missing required field" <> _name}, _protobuf} -> :ok
            {{:error, "unexpected key" <> _field}, _protobuf} -> :ok
            {{:error, _message}, protobuf} -> assert {:error, _message} = protobuf
          end
        end
      end
    end
  end

  test "decodes into the values the given message holds" do
    absent = %Binary.MessageMetadata{num_messages_in_batch: 0}
    metadata = required_only(Binary.MessageMetadata)

    assert Codec.decode(Codec.encode(metadata), absent).num_messages_in_batch == 0
    assert Codec.decode(Codec.encode(%{metadata | num_messages_in_batch: 7}), absent).num_messages_in_batch == 7
  end

  test "never decodes a truncated, altered or extended short property differently from protobuf" do
    encoded = Binary.KeyValue.encode(%Binary.KeyValue{key: "key", value: "é"})

    altered =
      for position <- 0..(byte_size(encoded) - 1), byte <- 0..255 do
        <<before::bytes-size(^position), _byte, rest::binary>> = encoded
        <<before::binary, byte, rest::binary>>
      end

    truncated = for size <- 0..byte_size(encoded), do: binary_part(encoded, 0, size)
    extended = for tail <- [encoded, <<240, 6, 1>>, <<0>>], do: encoded <> tail

    for bytes <- altered ++ truncated ++ extended do
      case {try_decode(fn -> Codec.decode(bytes, %Binary.KeyValue{}) end),
            try_decode(fn -> Binary.KeyValue.decode(bytes) end)} do
        {{:ok, decoded}, protobuf} -> assert {:ok, decoded} == protobuf
        {{:error, "missing required field" <> _name}, _protobuf} -> :ok
        {{:error, "unexpected key" <> _field}, _protobuf} -> :ok
        {{:error, _message}, protobuf} -> assert {:error, _message} = protobuf
      end
    end
  end

  test "encodes and decodes a string whose length takes three bytes" do
    property = %Binary.KeyValue{key: "key", value: String.duplicate("v", 16_384)}

    assert Codec.encode(property) == Binary.KeyValue.encode(property)
    assert Codec.decode(Codec.encode(property), %Binary.KeyValue{}) == property
  end

  test "decodes varints that are longer than needed or overflow as protobuf does" do
    size = <<3::5, 0::3>>
    id = <<8::5, 0::3>>
    ten_bytes = :binary.copy(<<0xFF>>, 9) <> <<2>>

    for {encoded, payload_size, sequence_id} <- [
          {<<size::binary, 0x81, 0, id::binary, 2>>, 1, 2},
          {<<size::binary, 0x80, 0x80, 0x80, 0x80, 8, id::binary, 2>>, -0x80000000, 2},
          {<<size::binary, 1, id::binary, ten_bytes::binary>>, 1, 0x7FFFFFFFFFFFFFFF}
        ] do
      metadata = %Binary.SingleMessageMetadata{payload_size: payload_size, sequence_id: sequence_id}

      assert Binary.SingleMessageMetadata.decode(encoded) == metadata
      assert Codec.decode(encoded, %Binary.SingleMessageMetadata{}) == metadata
    end
  end

  test "ignores the bits of a varint beyond the 64th as protobuf does" do
    overflow = :binary.copy(<<0x80>>, 9) <> <<2>>
    encoded = <<3::5, 0::3, 1, 4::5, 0::3, overflow::binary, 240, 6, overflow::binary>>

    assert %{compacted_out: false} = decoded = Codec.decode(encoded, %Binary.SingleMessageMetadata{})
    assert decoded == Binary.SingleMessageMetadata.decode(encoded)
  end

  test "limits how deep a message can nest in itself as protobuf does" do
    id = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
    nest = fn depth -> Enum.reduce(1..depth, id, &%{id | first_chunk_message_id: &2, partition: &1}) end

    encoded = Codec.encode(nest.(50))
    assert Codec.decode(encoded, %Binary.MessageIdData{}) == nest.(50)

    encoded = Codec.encode(nest.(200))
    assert_raise Protobuf.DecodeError, fn -> Codec.decode(encoded, %Binary.MessageIdData{}) end
  end

  test "decodes a repeated number sent as one packed run of values" do
    id = Binary.MessageIdData.encode(%Binary.MessageIdData{ledgerId: 1, entryId: 2, ack_set: [3]})
    encoded = id <> <<5::5, 2::3, 13, 4, 0xAC, 2, :binary.copy(<<0xFF>>, 9)::binary, 1>>

    assert Codec.decode(encoded, %Binary.MessageIdData{}).ack_set == [3, 4, 300, -1]
    assert Codec.decode(encoded, %Binary.MessageIdData{}) == Binary.MessageIdData.decode(encoded)
  end

  test "keeps the order of repeated values with other fields between them" do
    encoded =
      for ack_set <- [[3, 4], [5, 6]],
          into: <<>>,
          do: Binary.MessageIdData.encode(%Binary.MessageIdData{ledgerId: 1, entryId: 2, ack_set: ack_set})

    assert Codec.decode(encoded, %Binary.MessageIdData{}).ack_set == [3, 4, 5, 6]
    assert Codec.decode(encoded, %Binary.MessageIdData{}) == Binary.MessageIdData.decode(encoded)
  end

  test "raises on an unterminated varint and on field number zero" do
    for tail <- [<<8::5, 0::3, 0x80>>, <<0::5, 0::3, 1>>] do
      assert_raise Protobuf.DecodeError, fn ->
        Codec.decode(<<3::5, 0::3, 1, tail::binary>>, %Binary.SingleMessageMetadata{})
      end
    end
  end

  test "names the field whose value it refuses to encode" do
    invalid = [
      sequence_id: -1,
      sequence_id: 2 ** 64,
      producer_name: <<0xFF>>,
      uncompressed_size: 2 ** 32,
      compression: :BOGUS
    ]

    for {field, value} <- invalid do
      metadata = Map.put(required_only(Binary.MessageMetadata), field, value)

      assert_raise Protobuf.EncodeError, ~r/MessageMetadata##{field}/, fn -> Codec.encode(metadata) end
    end
  end

  test "encodes each field of a message's metadata, its default included, as protobuf decodes it" do
    required = required_only(Binary.MessageMetadata)
    required_fields = Codec.encode_metadata(Map.take(required, [:producer_name, :sequence_id, :publish_time]))

    for %{repeated?: false, name_atom: name} = field <- fields(Binary.MessageMetadata), value <- values(field) do
      encoded = Codec.encode_metadata([{name, value}])

      assert encoded != <<>>
      assert Binary.MessageMetadata.decode(required_fields <> encoded) == Map.put(required, name, value)
    end
  end

  test "leaves out the fields of a message's metadata that are nil" do
    assert Codec.encode_metadata(partition_key: nil, ordering_key: "k", schema_version: nil) ==
             Codec.encode_metadata(ordering_key: "k")
  end

  test "leaves other messages to protobuf" do
    flow = %Binary.CommandFlow{consumer_id: 1, messagePermits: 2}

    assert Codec.encode(flow) == Binary.CommandFlow.encode(flow)
    assert Codec.decode(Codec.encode(flow), %Binary.CommandFlow{}) == flow
  end

  # The required fields alone, then with each value of each other field, then with all of them.
  defp messages(module) do
    minimal = required_only(module)
    each = for field <- fields(module), value <- values(field), do: Map.put(minimal, field.name_atom, value)
    all = Enum.reduce(fields(module), minimal, &Map.put(&2, &1.name_atom, List.last(values(&1))))

    [minimal | each] ++ [all]
  end

  defp required_only(module) do
    struct(module, for(%{required?: true} = field <- fields(module), do: {field.name_atom, hd(values(field))}))
  end

  defp encode_fields(message, fields) do
    for field <- fields, value <- List.wrap(Map.fetch!(message, field.name_atom)), into: <<>> do
      IO.iodata_to_binary([field.encoded_fnum, encode_value(field.type, value)])
    end
  end

  defp encode_value(module, %module{} = message), do: Protobuf.Wire.encode(:bytes, module.encode(message))
  defp encode_value(type, value), do: Protobuf.Wire.encode(type, value)

  defp values(%{repeated?: true} = field) do
    values = values(%{field | repeated?: false})
    [Enum.take(values, 1), values]
  end

  defp values(%{type: :string}), do: ["", "é", String.duplicate("s", 128)]
  defp values(%{type: :bytes}), do: ["", <<0xFF>>, :binary.copy("b", 128)]
  defp values(%{type: :bool}), do: [false, true]
  defp values(%{type: {:enum, module}}), do: Map.keys(module.mapping())
  defp values(%{type: :int32}), do: [0, -1, -0x80000000 | Enum.filter(@varint_boundaries, &(&1 < 2 ** 31))]
  defp values(%{type: :uint32}), do: [0, 0xFFFFFFFF | Enum.filter(@varint_boundaries, &(&1 < 2 ** 32))]
  defp values(%{type: :int64}), do: [0, -1, -(2 ** 63) | Enum.filter(@varint_boundaries, &(&1 < 2 ** 63))]
  defp values(%{type: :uint64}), do: [0, 2 ** 64 - 1 | @varint_boundaries]
  defp values(%{embedded?: true, type: module}), do: [required_only(module)]

  defp fields(module), do: Map.values(module.__message_props__().field_props)

  defp try_decode(decode) do
    {:ok, decode.()}
  rescue
    exception -> {:error, Exception.message(exception)}
  end
end
