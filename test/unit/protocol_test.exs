defmodule Pulsar.ProtocolTest do
  use ExUnit.Case, async: true

  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Binary.Pulsar.Proto.BaseCommand

  @magic_message 0x0E01
  @magic_broker_entry 0x0E02

  describe "latest_version/0" do
    test "returns the highest protocol version declared in the schema" do
      versions =
        %Binary.ProtocolVersion{}
        |> Map.keys()
        |> Enum.flat_map(fn key ->
          case Atom.to_string(key) do
            "v" <> version -> [String.to_integer(version)]
            _other -> []
          end
        end)

      assert Protocol.latest_version() == Enum.max(versions)
    end

    test "is an integer suitable for CommandConnect.protocol_version" do
      assert is_integer(Protocol.latest_version())
      assert Protocol.latest_version() > 0
    end
  end

  describe "encode/1 framing" do
    test "frames a command as total_size, command_size and the command itself" do
      frame = Protocol.encode(%Binary.CommandPing{})

      assert <<total_size::32, command_size::32, command::bytes-size(command_size)>> = frame
      assert total_size == command_size + 4
      assert byte_size(frame) == total_size + 4
      assert %BaseCommand{type: :PING} = BaseCommand.decode(command)
    end

    test "total_size never counts its own 4 bytes" do
      for type <- schema_command_types() do
        {_field, module} = schema_oneof_for(type)
        frame = Protocol.encode(sample_command(module))
        <<total_size::32, _rest::binary>> = frame

        assert byte_size(frame) - 4 == total_size,
               "total_size must describe everything after the size prefix, for #{inspect(module)}"
      end
    end

    test "sets the BaseCommand type and populates the matching oneof field" do
      for type <- schema_command_types() do
        {field, module} = schema_oneof_for(type)
        command = sample_command(module)

        <<_total_size::32, command_size::32, encoded::bytes-size(command_size)>> = Protocol.encode(command)

        base_command = BaseCommand.decode(encoded)

        assert base_command.type == type
        assert Map.fetch!(base_command, field) == command
        assert encoded == BaseCommand.encode(Map.put(%BaseCommand{type: type}, field, command))
      end
    end

    # A length takes another byte at 128, 16,384 and 2,097,152.
    test "encodes the length of a command on either side of each varint boundary" do
      for boundary <- [128, 16_384, 2_097_152], topic_size <- (boundary - 16)..(boundary + 8) do
        command = %Binary.CommandLookupTopic{topic: String.duplicate("t", topic_size), request_id: 1}

        <<_total_size::32, command_size::32, encoded::bytes-size(command_size)>> = Protocol.encode(command)

        assert encoded == BaseCommand.encode(%BaseCommand{type: :LOOKUP, lookupTopic: command})
      end
    end
  end

  describe "encode_single_message_metadata/1" do
    test "produces protobuf's bytes on either side of each varint boundary" do
      numbers = [0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 5_242_880]

      for size <- numbers, sequence_id <- [0xFFFFFFFFFFFFFFFF | numbers] do
        metadata = %Binary.SingleMessageMetadata{payload_size: size, sequence_id: sequence_id}

        assert Protocol.encode_single_message_metadata(metadata) == Binary.SingleMessageMetadata.encode(metadata)
      end
    end

    test "keeps any other field that is set" do
      plain = %Binary.SingleMessageMetadata{payload_size: 1, sequence_id: 2}
      fields = Map.values(Binary.SingleMessageMetadata.__message_props__().field_props)
      refute Enum.empty?(fields)

      for %{name_atom: field} = props <- fields, field not in [:payload_size, :sequence_id] do
        value = sample_value(props)
        metadata = Map.put(plain, field, if(props.repeated?, do: [value], else: value))
        encoded = Protocol.encode_single_message_metadata(metadata)

        assert Binary.SingleMessageMetadata.decode(encoded) == metadata
      end
    end
  end

  describe "decode_single_message_metadata/1" do
    test "reads what protobuf encodes on either side of each varint boundary" do
      numbers = [0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 5_242_880]
      sequence_ids = [0x7FFFFFFFFFFFFFFF, 0x8000000000000000, 0xFFFFFFFFFFFFFFFF | numbers]

      for size <- [0x7FFFFFFF | numbers], sequence_id <- sequence_ids do
        metadata = %Binary.SingleMessageMetadata{payload_size: size, sequence_id: sequence_id}
        encoded = Binary.SingleMessageMetadata.encode(metadata)

        assert Protocol.decode_single_message_metadata(encoded) == metadata
      end
    end

    test "keeps any other field that is set" do
      plain = %Binary.SingleMessageMetadata{payload_size: 1, sequence_id: 2}
      fields = Map.values(Binary.SingleMessageMetadata.__message_props__().field_props)
      refute Enum.empty?(fields)

      for %{name_atom: field} = props <- fields, field not in [:payload_size, :sequence_id] do
        value = sample_value(props)
        metadata = Map.put(plain, field, if(props.repeated?, do: [value], else: value))
        encoded = Binary.SingleMessageMetadata.encode(metadata)

        assert Protocol.decode_single_message_metadata(encoded) == metadata
      end
    end

    test "reads encodings other than protobuf's own as protobuf does" do
      size = <<3::5, 0::3>>
      id = <<8::5, 0::3>>

      for {encoded, payload_size, sequence_id} <- [
            {<<size::binary, 1>>, 1, nil},
            {<<id::binary, 2, size::binary, 1>>, 1, 2},
            {<<size::binary, 1, size::binary, 5, id::binary, 2>>, 5, 2},
            {<<size::binary, 0x81, 0, id::binary, 2>>, 1, 2},
            {<<size::binary, 0x80, 0x80, 0x80, 0x80, 8, id::binary, 2>>, -0x80000000, 2}
          ] do
        metadata = %Binary.SingleMessageMetadata{payload_size: payload_size, sequence_id: sequence_id}

        assert Binary.SingleMessageMetadata.decode(encoded) == metadata
        assert Protocol.decode_single_message_metadata(encoded) == metadata
      end
    end

    test "decodes an overflowing sequence id as protobuf does" do
      encoded = <<24, 1, 64>> <> :binary.copy(<<0xFF>>, 9) <> <<2>>

      assert Protocol.decode_single_message_metadata(encoded) == Binary.SingleMessageMetadata.decode(encoded)
    end

    test "raises on truncated and trailing bytes" do
      for tail <- [<<0x80>>, <<2, 0>>] do
        assert_raise Protobuf.DecodeError, fn ->
          Protocol.decode_single_message_metadata(<<3::5, 0::3, 1, 8::5, 0::3, tail::binary>>)
        end
      end
    end
  end

  describe "decode/1 of command-only frames" do
    test "round-trips every command type declared in the schema" do
      types = schema_command_types()

      # Guards against the reflection silently yielding nothing, which would
      # make the loop below vacuously true.
      refute Enum.empty?(types)

      # MESSAGE is an envelope rather than a standalone command, so a frame holding
      # only the command is covered separately below.
      for type <- types -- [:MESSAGE] do
        {_field, module} = schema_oneof_for(type)
        command = sample_command(module)

        assert Protocol.decode(Protocol.encode(command)) == {:ok, command},
               "expected #{type} to round-trip as a #{inspect(module)}"
      end
    end

    test "flags a MESSAGE frame that stops at the command" do
      command = %Binary.CommandMessage{consumer_id: 7, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 2}}

      assert {:invalid, ^command, <<>>, :malformed_frame} = Protocol.decode(Protocol.encode(command))
    end

    test "preserves the broker's explicit partition and any delivery fields" do
      # For a non-partitioned topic the broker writes -1, which protobuf omits by default.
      unset = :binary.copy(<<0xFF>>, 9) <> <<1>>

      for partition <- [unset, <<2>>], extra <- [<<>>, <<24, 3, 32, 5>>] do
        id = <<8, 128, 1, 16, 128, 128, 1, 24, partition::binary>>
        body = <<8, 172, 2, 18, byte_size(id), id::binary, extra::binary>>
        encoded = <<8, 9, 74, byte_size(body), body::binary>>
        expected = BaseCommand.decode(encoded).message

        assert {:invalid, ^expected, <<>>, :malformed_frame} = Protocol.decode(command_only_frame(encoded))
      end
    end

    test "rejects a delivery missing the ledger or entry id" do
      for id <- [<<>>, <<8, 3>>, <<16, 4>>] do
        [delivery, _receipt] = commands_with_id(id)
        assert Protocol.decode(command_only_frame(delivery)) == {:error, :malformed_command}
      end
    end

    test "rejects unterminated entry ids in deliveries and receipts" do
      for id <- [<<8, 3, 16, 0x80>>, <<8, 3, 16>> <> :binary.copy(<<0x80>>, 10)],
          encoded <- commands_with_id(id) do
        assert Protocol.decode(command_only_frame(encoded)) == {:error, :malformed_command}
      end
    end

    test "decodes an overflowing entry id as protobuf does" do
      id = <<8, 3, 16>> <> :binary.copy(<<0xFF>>, 9) <> <<2>>
      [delivery, receipt] = commands_with_id(id)
      message = BaseCommand.decode(delivery).message
      send_receipt = BaseCommand.decode(receipt).send_receipt

      assert {:invalid, ^message, <<>>, :malformed_frame} = Protocol.decode(command_only_frame(delivery))
      assert {:ok, ^send_receipt} = Protocol.decode(command_only_frame(receipt))
    end

    test "keeps the broker's sequence numbers and message id in send receipts" do
      max = 0xFFFFFFFFFFFFFFFF
      id = %Binary.MessageIdData{ledgerId: 16_384, entryId: 128}

      for sequence <- [0, 127, 128, 16_384, max],
          highest <- [0, sequence + 1, max],
          highest <= max,
          message_id <- [id, %{id | partition: 2}, %{id | ledgerId: max, entryId: max}] do
        receipt = %Binary.CommandSendReceipt{
          producer_id: 300,
          sequence_id: sequence,
          highest_sequence_id: highest,
          message_id: message_id
        }

        frame = frame_base_command(%BaseCommand{type: :SEND_RECEIPT, send_receipt: receipt})
        assert Protocol.decode(frame) == {:ok, receipt}
      end
    end

    test "rejects an unterminated highest sequence id in a receipt" do
      for highest <- [<<>>, <<0x80>>, :binary.copy(<<0x80>>, 10)] do
        encoded = receipt_with_highest(highest)
        assert Protocol.decode(command_only_frame(encoded)) == {:error, :malformed_command}
      end
    end

    test "decodes an overflowing or repeated highest sequence id as protobuf does" do
      for highest <- [:binary.copy(<<0xFF>>, 9) <> <<2>>, <<3, 32, 4>>] do
        encoded = receipt_with_highest(highest)
        assert Protocol.decode(command_only_frame(encoded)) == {:ok, BaseCommand.decode(encoded).send_receipt}
      end
    end

    test "rejects a send receipt with a truncated message id" do
      receipt = %Binary.CommandSendReceipt{
        producer_id: 1,
        sequence_id: 2,
        highest_sequence_id: 0xFFFFFFFFFFFFFFFF,
        message_id: %Binary.MessageIdData{ledgerId: 3, entryId: 4}
      }

      encoded = BaseCommand.encode(%BaseCommand{type: :SEND_RECEIPT, send_receipt: receipt})
      <<prefix::binary-size(9), 4, 8, 3, 16, 4, rest::binary>> = encoded

      for {length, entry} <- [{3, 4}, {4, 0x80}] do
        frame = command_only_frame(<<prefix::binary, length, 8, 3, 16, entry, rest::binary>>)
        assert Protocol.decode(frame) == {:error, :malformed_command}
      end
    end

    test "decodes a broker-sent command frame" do
      success = %Binary.CommandSuccess{request_id: 42}
      frame = frame_base_command(%BaseCommand{type: :SUCCESS, success: success})

      assert Protocol.decode(frame) == {:ok, success}
    end
  end

  describe "encode/3" do
    setup do
      %{
        command: %Binary.CommandSend{producer_id: 7, sequence_id: 3},
        metadata: %Binary.MessageMetadata{producer_name: "p", sequence_id: 3, publish_time: 1_700_000_000_000},
        payload: "hello world"
      }
    end

    test "matches protobuf's wire bytes for plain sends and sends with extra fields", ctx do
      for id <- [0, 127, 128, 16_383, 16_384, 0xFFFFFFFFFFFFFFFF] do
        command = %Binary.CommandSend{producer_id: id, sequence_id: id}

        metadata = %{
          ctx.metadata
          | producer_name: String.duplicate("p", 128),
            sequence_id: id,
            event_time: nil,
            uncompressed_size: byte_size(ctx.payload),
            schema_version: ""
        }

        for send <- [command, %{command | is_chunk: true}],
            meta <- [metadata, %{metadata | partition_key: "key"}, %{metadata | schema_version: nil}] do
          encoded = BaseCommand.encode(%BaseCommand{type: :SEND, send: send})
          expected = raw_message_frame(encoded, Binary.MessageMetadata.encode(meta), ctx.payload)
          assert IO.iodata_to_binary(Protocol.encode(send, meta, ctx.payload)) == expected
        end
      end
    end

    test "matches protobuf's wire bytes for batches with and without extra fields", ctx do
      for count <- [2, 100, 127, 128, 16_384], highest <- [count - 1, 0xFFFFFFFFFFFFFFFF] do
        first = highest - count + 1

        command = %Binary.CommandSend{
          producer_id: 128,
          sequence_id: first,
          num_messages: count,
          highest_sequence_id: highest
        }

        metadata = %{
          ctx.metadata
          | sequence_id: first,
            highest_sequence_id: highest,
            num_messages_in_batch: count,
            uncompressed_size: byte_size(ctx.payload),
            schema_version: ""
        }

        for send <- [command, %{command | marker: true}, %{command | highest_sequence_id: 0}],
            meta <- [
              metadata,
              %{metadata | partition_key: "key"},
              %{metadata | compression: :ZSTD},
              %{metadata | highest_sequence_id: 0},
              %{metadata | uncompressed_size: 0},
              %{metadata | schema_version: nil}
            ] do
          encoded = BaseCommand.encode(%BaseCommand{type: :SEND, send: send})
          expected = raw_message_frame(encoded, Binary.MessageMetadata.encode(meta), ctx.payload)
          assert IO.iodata_to_binary(Protocol.encode_batch(send, meta, ctx.payload)) == expected
        end
      end
    end

    test "lays out command, magic, checksum, metadata and payload", ctx do
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, ctx.payload))

      assert <<total_size::32, command_size::32, command::bytes-size(command_size), @magic_message::16, _checksum::32,
               metadata_size::32, metadata::bytes-size(metadata_size), payload::binary>> = frame

      assert byte_size(frame) == total_size + 4
      assert %BaseCommand{type: :SEND} = BaseCommand.decode(command)
      assert Binary.MessageMetadata.decode(metadata) == ctx.metadata
      assert payload == ctx.payload
    end

    test "carries is_chunk, which no consumer-facing struct exposes", ctx do
      frame = IO.iodata_to_binary(Protocol.encode(%{ctx.command | is_chunk: true}, ctx.metadata, ctx.payload))

      assert {:ok, {command, _metadata, _payload, nil}} = Protocol.decode(frame)
      assert command.is_chunk
    end

    test "checksum covers the metadata size, metadata and payload", ctx do
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, ctx.payload))

      <<_total_size::32, command_size::32, _command::bytes-size(command_size), @magic_message::16, checksum::32,
        checksummed::binary>> = frame

      assert checksum == :crc32cer.nif(checksummed)
    end

    test "round-trips through decode/1", ctx do
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, ctx.payload))

      assert {:ok, {command, metadata, payload, nil}} = Protocol.decode(frame)
      assert command == ctx.command
      assert metadata == %{ctx.metadata | num_messages_in_batch: 0}
      assert payload == ctx.payload
    end

    test "preserves an explicit one-message batch marker", ctx do
      frame = IO.iodata_to_binary(Protocol.encode_batch(ctx.command, ctx.metadata, ctx.payload))

      assert {:ok, {_command, metadata, _payload, nil}} = Protocol.decode(frame)
      assert metadata.num_messages_in_batch == 1
    end

    test "does not mistake the batch count's tag byte in another field for the count", ctx do
      metadata = %{ctx.metadata | producer_name: "X"}
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, metadata, ctx.payload))

      assert {:ok, {_command, decoded, _payload, nil}} = Protocol.decode(frame)
      assert decoded == %{metadata | num_messages_in_batch: 0}
    end

    test "preserves a non-default batch count and the rest of the metadata", ctx do
      metadata = %{ctx.metadata | num_messages_in_batch: 100, partition_key: "key"}
      frame = IO.iodata_to_binary(Protocol.encode_batch(ctx.command, metadata, ctx.payload))

      assert {:ok, {_command, ^metadata, _payload, nil}} = Protocol.decode(frame)
    end

    test "frames a payload in pieces as it does the whole", ctx do
      pieces = [["hel", "lo"], " ", [["world"]]]

      frame = Protocol.encode(ctx.command, ctx.metadata, pieces)
      assert [_header, ^pieces] = frame
      assert IO.iodata_to_binary(frame) == IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, ctx.payload))
    end

    test "handles an empty payload", ctx do
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, ""))

      assert {:ok, {_command, _metadata, "", nil}} = Protocol.decode(frame)
    end

    test "handles a payload large enough to need multi-byte varints", ctx do
      payload = :binary.copy("x", 100_000)
      frame = IO.iodata_to_binary(Protocol.encode(ctx.command, ctx.metadata, payload))

      assert {:ok, {_command, _metadata, ^payload, nil}} = Protocol.decode(frame)
    end
  end

  describe "decode_stream/3" do
    setup do
      %{ping: Protocol.encode(%Binary.CommandPing{}), pong: Protocol.encode(%Binary.CommandPong{})}
    end

    test "returns nothing for an empty buffer" do
      assert {:ok, [], buffer} = decode_stream(<<>>)
      assert buffered(buffer) == <<>>
    end

    test "buffers a fragment shorter than the length prefix", ctx do
      fragment = binary_part(ctx.ping, 0, 3)

      assert {:ok, [], buffer} = decode_stream(fragment)
      assert buffered(buffer) == fragment
    end

    test "buffers a complete length prefix with no body", ctx do
      header = binary_part(ctx.ping, 0, 4)

      assert {:ok, [], buffer} = decode_stream(header)
      assert buffered(buffer) == header
    end

    test "decodes a single complete frame", ctx do
      assert {:ok, [%Binary.CommandPing{}], _empty} = decode_stream(ctx.ping)
    end

    test "decodes several frames from one buffer in order", ctx do
      buffer = ctx.ping <> ctx.pong <> ctx.ping

      assert {:ok, commands, _empty} = decode_stream(buffer)
      assert [%Binary.CommandPing{}, %Binary.CommandPong{}, %Binary.CommandPing{}] = commands
    end

    test "returns the trailing bytes of an incomplete frame", ctx do
      partial = binary_part(ctx.pong, 0, 5)

      assert {:ok, [%Binary.CommandPing{}], buffer} = decode_stream(ctx.ping <> partial)
      assert buffered(buffer) == partial
    end

    test "reassembles a frame delivered one byte at a time", ctx do
      chunks = for <<byte <- ctx.ping>>, do: <<byte>>

      assert {:ok, [%Binary.CommandPing{}], _empty} = feed(chunks)
    end

    test "reassembles a frame split at every possible offset", ctx do
      for offset <- 0..byte_size(ctx.ping) do
        head = binary_part(ctx.ping, 0, offset)
        tail = binary_part(ctx.ping, offset, byte_size(ctx.ping) - offset)

        assert {:ok, [%Binary.CommandPing{}], _empty} = feed([head, tail]),
               "frame split at offset #{offset} did not reassemble"
      end
    end

    test "keeps frame order when a chunk boundary falls mid-frame", ctx do
      buffer = ctx.ping <> ctx.pong
      split = byte_size(ctx.ping) + 3

      chunks = [binary_part(buffer, 0, split), binary_part(buffer, split, byte_size(buffer) - split)]

      assert {:ok, commands, _empty} = feed(chunks)
      assert [%Binary.CommandPing{}, %Binary.CommandPong{}] = commands
    end

    test "carries on past a corrupt frame, keeping the frames around it", ctx do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

      frame = message_frame(command, metadata, "payload")
      corrupted = binary_part(frame, 0, byte_size(frame) - 7) <> "corrupt"

      assert {:ok, commands, _empty} = decode_stream(ctx.ping <> corrupted <> ctx.pong)

      assert [%Binary.CommandPing{}, {^command, rest}, %Binary.CommandPong{}] = commands
      assert {:invalid, ^command, "corrupt", :checksum_mismatch} = Protocol.decode_message(command, rest)
    end

    test "returns a message frame as its command and the bytes after it, unparsed" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      frame = message_frame(command, metadata, "payload")
      <<_total_size::32, size::32, _command::bytes-size(size), rest::binary>> = frame
      bare = Protocol.encode(command)

      assert {:ok, [{^command, ^rest}, {^command, <<>>}], _empty} = decode_stream(frame <> bare)
    end

    test "halts at a command that does not decode, whatever follows it", ctx do
      message = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

      <<_total_size::32, size::32, _command::bytes-size(size), rest::binary>> =
        message_frame(message, metadata, "payload")

      garbled = <<0xFF, 0xFF>>
      frame = <<4 + byte_size(garbled) + byte_size(rest)::32, byte_size(garbled)::32, garbled::binary, rest::binary>>

      assert {:error, _reason} = decode_stream(ctx.ping <> frame)
    end

    test "halts at a command other than a message trailed by sections that do not decode", ctx do
      command = BaseCommand.encode(%BaseCommand{type: :SUCCESS, success: %Binary.CommandSuccess{request_id: 1}})
      frame = raw_message_frame(command, <<255, 255, 255, 255>>, "payload")

      assert decode_stream(ctx.ping <> frame) == {:error, :malformed_message_metadata}
    end

    test "halts when a frame does not match the framing at all", ctx do
      garbage = <<0::32, 0::32>>

      assert decode_stream(ctx.ping <> garbage) == {:error, :malformed_frame}
    end

    test "rejects an oversized frame on its length prefix alone" do
      max = Protocol.default_max_frame_size()
      oversized = <<max - 3::32>>

      assert byte_size(oversized) == 4
      assert decode_stream(oversized) == {:error, {:frame_too_large, max + 1}}
    end

    test "accepts a length prefix at exactly the maximum frame size" do
      prefix = <<Protocol.default_max_frame_size() - 4::32>>

      assert {:ok, [], buffer} = decode_stream(prefix)
      assert buffered(buffer) == prefix
    end

    test "rejects a length prefix claiming the largest value the field can hold" do
      assert decode_stream(<<0xFFFFFFFF::32, 0::32>>) ==
               {:error, {:frame_too_large, 0xFFFFFFFF + 4}}
    end

    test "rejects an oversized frame before the frames behind it are decoded", ctx do
      max = Protocol.default_max_frame_size()

      assert decode_stream(ctx.ping <> <<max::32>>) == {:error, {:frame_too_large, max + 4}}
    end

    test "takes the limit from the caller, not from global config", ctx do
      assert {:ok, [%Binary.CommandPing{}], buffer} = decode_stream(ctx.ping, byte_size(ctx.ping))
      assert buffered(buffer) == <<>>

      assert decode_stream(ctx.ping, byte_size(ctx.ping) - 1) ==
               {:error, {:frame_too_large, byte_size(ctx.ping)}}
    end

    test "reassembles a large message frame split across many chunks" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      payload = :binary.copy("x", 100_000)

      frame = message_frame(command, metadata, payload)
      chunks = chunk_every(frame, 1_400)

      assert {:ok, [{^command, rest}], _empty} = feed(chunks)
      assert {:ok, {^command, _metadata, ^payload, nil}} = Protocol.decode_message(command, rest)
    end
  end

  describe "decode/1 of message frames" do
    test "decodes a MESSAGE frame without broker entry metadata" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

      frame = message_frame(command, metadata, "payload")

      assert {:ok, {^command, decoded_metadata, "payload", nil}} = Protocol.decode(frame)
      assert decoded_metadata == %{metadata | num_messages_in_batch: 0}
    end

    test "decodes a MESSAGE frame with broker entry metadata" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      broker_entry = %Binary.BrokerEntryMetadata{broker_timestamp: 1_700_000_000_000, index: 99}

      frame = message_frame(command, metadata, "payload", broker_entry_metadata: broker_entry)

      assert {:ok, {^command, decoded_metadata, "payload", decoded_broker_entry}} = Protocol.decode(frame)
      assert decoded_metadata == %{metadata | num_messages_in_batch: 0}
      assert decoded_broker_entry == broker_entry
    end

    test "decodes every combination of the two optional sections" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      broker_entry = %Binary.BrokerEntryMetadata{broker_timestamp: 1_700_000_000_000, index: 99}

      combinations = [
        {"checksum, broker entry metadata", [checksum: true, broker_entry_metadata: broker_entry], broker_entry},
        {"checksum, no broker entry metadata", [checksum: true], nil},
        {"no checksum, broker entry metadata", [checksum: false, broker_entry_metadata: broker_entry], broker_entry},
        {"no checksum, no broker entry metadata", [checksum: false], nil}
      ]

      for {label, opts, expected_broker_entry} <- combinations do
        frame = message_frame(command, metadata, "payload", opts)

        assert {:ok, {^command, decoded_metadata, "payload", decoded_broker_entry}} = Protocol.decode(frame),
               "failed to decode a frame with #{label}"

        assert decoded_metadata == %{metadata | num_messages_in_batch: 0}
        assert decoded_broker_entry == expected_broker_entry
      end
    end

    test "treats a payload containing the message magic as opaque bytes" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      payload = <<@magic_message::16, 0, 0, 0, 0, "not a frame">>

      frame = message_frame(command, metadata, payload)

      assert {:ok, {_command, _metadata, ^payload, nil}} = Protocol.decode(frame)
    end
  end

  describe "decode/1 on damaged input" do
    setup do
      command = %Binary.CommandMessage{consumer_id: 3, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

      %{command: command, frame: message_frame(command, metadata, "aaaa")}
    end

    test "reports a frame whose payload does not match its checksum", ctx do
      corrupted = binary_part(ctx.frame, 0, byte_size(ctx.frame) - 4) <> "bbbb"

      assert {:invalid, command, bytes, :checksum_mismatch} = Protocol.decode(corrupted)
      assert command == ctx.command
      # The framing still locates the payload; only its contents are wrong.
      assert bytes == "bbbb"
    end

    test "keeps the whole message section when the framing cannot locate a payload", ctx do
      <<total_size::32, command_size::32, command::bytes-size(command_size), @magic_message::16, _checksum::32,
        _rest::binary>> = ctx.frame

      # A metadata size past the end of the section leaves nothing to slice.
      section = <<0xFFFFFFFF::32, "nonsense">>

      corrupted =
        <<total_size::32, command_size::32, command::binary, @magic_message::16, 0::32, section::binary>>

      assert {:invalid, _command, ^section, :checksum_mismatch} = Protocol.decode(corrupted)
    end

    test "rejects a frame whose metadata does not match its checksum", ctx do
      <<_total_size::32, command_size::32, _rest::binary>> = ctx.frame
      offset = 18 + command_size

      <<head::bytes-size(^offset), byte, tail::binary>> = ctx.frame
      corrupted = <<head::binary, Bitwise.bxor(byte, 0xFF), tail::binary>>

      assert {:invalid, _command, _bytes, :checksum_mismatch} = Protocol.decode(corrupted)
    end

    test "accepts a frame that is bit-for-bit intact", ctx do
      assert {:ok, {_command, _metadata, "aaaa", nil}} = Protocol.decode(ctx.frame)
    end

    test "rejects a truncated frame" do
      <<partial::bytes-size(6), _rest::binary>> = Protocol.encode(%Binary.CommandPing{})

      assert Protocol.decode(partial) == {:error, :malformed_frame}
    end

    test "rejects an empty binary" do
      assert Protocol.decode(<<>>) == {:error, :malformed_frame}
    end

    test "rejects a frame claiming a metadata size larger than its payload", ctx do
      <<total_size::32, command_size::32, command::bytes-size(command_size), @magic_message::16, _checksum::32,
        _metadata_size::32, rest::binary>> = ctx.frame

      checksummed = <<0xFFFF::32, rest::binary>>

      corrupted =
        <<total_size::32, command_size::32, command::binary, @magic_message::16, :crc32cer.nif(checksummed)::32,
          checksummed::binary>>

      assert {:invalid, _command, _bytes, :malformed_frame} = Protocol.decode(corrupted)
    end

    test "rejects rather than flags a non-message frame trailed by unparseable bytes" do
      command = BaseCommand.encode(%BaseCommand{type: :SUCCESS, success: %Binary.CommandSuccess{request_id: 1}})
      frame = raw_message_frame(command, <<255, 255, 255, 255>>, "payload")

      assert Protocol.decode(frame) == {:error, :malformed_message_metadata}
    end

    test "rejects a command type the vendored schema does not know" do
      unknown_type = 99
      command = <<8, unknown_type>>

      assert Protocol.decode(command_only_frame(command)) == {:error, {:unsupported_command_type, unknown_type}}
    end

    test "rejects a frame whose command is missing its required type" do
      assert Protocol.decode(command_only_frame(<<>>)) == {:error, :malformed_command}
    end

    test "rejects a known command type without its matching command" do
      frame = frame_base_command(%BaseCommand{type: :PING})

      assert Protocol.decode(frame) == {:error, :malformed_command}
    end

    test "rejects a command whose own required fields are absent" do
      # type: MESSAGE, message: CommandMessage{consumer_id: 1} with no message_id,
      # hand-encoded because BaseCommand.encode/1 refuses to build it.
      command = <<8, 9, 74, 2, 8, 1>>

      assert %BaseCommand{type: :MESSAGE, message: %Binary.CommandMessage{message_id: nil}} =
               BaseCommand.decode(command)

      assert Protocol.decode(command_only_frame(command)) == {:error, :malformed_command}
    end

    test "rejects a command whose required nested message lacks its own required fields" do
      # type: SCALABLE_TOPIC_ASSIGNMENT_UPDATE, scalableTopicAssignmentUpdate:
      # CommandScalableTopicAssignmentUpdate{consumer_id: 1, assignment: <<>>}, whose
      # ScalableConsumerAssignment has no layout_epoch. Hand-encoded for the same reason.
      command = <<8, 75, 0xDA, 0x04, 4, 8, 1, 18, 0>>

      assert %BaseCommand{
               type: :SCALABLE_TOPIC_ASSIGNMENT_UPDATE,
               scalableTopicAssignmentUpdate: %Binary.CommandScalableTopicAssignmentUpdate{
                 assignment: %Binary.ScalableConsumerAssignment{layout_epoch: nil}
               }
             } = BaseCommand.decode(command)

      assert Protocol.decode(command_only_frame(command)) == {:error, :malformed_command}
    end

    test "flags a message frame whose metadata is missing its required fields" do
      command =
        BaseCommand.encode(%BaseCommand{
          type: :MESSAGE,
          message: %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}
        })

      frame = raw_message_frame(command, <<>>, "payload")

      assert {:invalid, _command, _bytes, :malformed_message_metadata} = Protocol.decode(frame)
    end

    test "rejects a frame whose command bytes protobuf cannot read" do
      assert Protocol.decode(command_only_frame(<<255, 255, 255, 255>>)) == {:error, :malformed_command}
    end

    test "does not leak unexpected protobuf decoder exceptions" do
      assert Protocol.decode(command_only_frame(<<0xF5, 0x0E>>)) == {:error, :malformed_command}
    end

    test "rejects a message frame whose metadata bytes protobuf cannot read" do
      command =
        BaseCommand.encode(%BaseCommand{
          type: :MESSAGE,
          message: %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}
        })

      frame = raw_message_frame(command, <<255, 255, 255, 255>>, "payload")

      assert {:invalid, _command, _bytes, :malformed_message_metadata} = Protocol.decode(frame)
    end

    test "reports a bad checksum before touching the broker entry metadata" do
      command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      broker_entry = %Binary.BrokerEntryMetadata{broker_timestamp: 1, index: 1}

      frame = message_frame(command, metadata, "payload", broker_entry_metadata: broker_entry)

      corrupted =
        frame
        |> binary_part(0, byte_size(frame) - 4)
        |> Kernel.<>("bbbb")
        |> corrupt_broker_entry_metadata()

      assert {:invalid, _command, _bytes, :checksum_mismatch} = Protocol.decode(corrupted)
    end

    test "never raises, whatever the bytes are", ctx do
      frames =
        [<<>>, <<0>>, <<0::32>>, <<4::32, 0::32>>, <<0xFFFFFFFF::32, 0::32>>, ctx.frame] ++
          truncations(ctx.frame) ++ bit_flips(ctx.frame)

      for frame <- frames do
        result =
          try do
            Protocol.decode(frame)
          rescue
            error -> {:raised, error}
          catch
            kind, value -> {:caught, kind, value}
          end

        assert match?({:ok, _}, result) or match?({:error, _}, result) or
                 match?({:invalid, _, _, _}, result),
               "decode/1 must not raise, got #{inspect(result)} for #{inspect(frame, limit: 8)}"
      end
    end
  end

  describe "decode_message/2" do
    setup do
      command = %Binary.CommandMessage{consumer_id: 3, message_id: %Binary.MessageIdData{ledgerId: 5, entryId: 6}}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}
      broker_entry = %Binary.BrokerEntryMetadata{broker_timestamp: 1, index: 1}

      frames = [
        message_frame(command, metadata, "aaaa"),
        message_frame(command, metadata, "aaaa", checksum: false),
        message_frame(command, metadata, "aaaa", broker_entry_metadata: broker_entry),
        message_frame(command, metadata, "aaaa", broker_entry_metadata: broker_entry, checksum: false)
      ]

      %{command: command, frames: frames}
    end

    test "decodes what follows a message's command as decode/1 decodes the whole frame", ctx do
      variants =
        for frame <- ctx.frames,
            <<_total_size::32, size::32, command::bytes-size(size), rest::binary>> = frame,
            rest <- [rest | truncations(rest) ++ bit_flips(rest)] do
          <<4 + size + byte_size(rest)::32, size::32, command::binary, rest::binary>>
        end

      for frame <- variants do
        assert {:ok, [{command, rest}], _empty} = decode_stream(frame)
        assert Protocol.decode_message(command, rest) == Protocol.decode(frame)
      end
    end

    test "reports each reason with the bytes it could recover", ctx do
      broker_entry = %Binary.BrokerEntryMetadata{broker_timestamp: 1, index: 1}
      metadata = %Binary.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

      bad_broker_entry =
        ctx.command
        |> message_frame(metadata, "aaaa", broker_entry_metadata: broker_entry)
        |> corrupt_broker_entry_metadata()
        |> rest_of()

      assert Protocol.decode_message(ctx.command, bad_broker_entry) ==
               {:invalid, ctx.command, "aaaa", :malformed_broker_entry_metadata}

      assert Protocol.decode_message(ctx.command, <<4::32, 255, 255, 255, 255, "aaaa">>) ==
               {:invalid, ctx.command, "aaaa", :malformed_message_metadata}

      assert Protocol.decode_message(ctx.command, <<99::32, "aaaa">>) ==
               {:invalid, ctx.command, <<99::32, "aaaa">>, :malformed_frame}

      assert Protocol.decode_message(ctx.command, <<>>) == {:invalid, ctx.command, <<>>, :malformed_frame}
    end

    test "never raises on damaged contents under a checksum that matches them", ctx do
      <<@magic_message::16, _checksum::32, checksummed::binary>> = ctx.frames |> hd() |> rest_of()

      for damaged <- truncations(checksummed) ++ bit_flips(checksummed) do
        rest = <<@magic_message::16, :crc32cer.nif(damaged)::32, damaged::binary>>
        result = Protocol.decode_message(ctx.command, rest)

        assert match?({:ok, {_command, _metadata, _payload, _broker_metadata}}, result) or
                 match?({:invalid, _command, _bytes, _reason}, result)
      end
    end
  end

  describe "to_key_value_list/1" do
    test "returns an empty list for nil" do
      assert Protocol.to_key_value_list(nil) == []
    end

    test "returns an empty list for an empty map" do
      assert Protocol.to_key_value_list(%{}) == []
    end

    test "converts a map into KeyValue structs" do
      assert Protocol.to_key_value_list(%{"trace_id" => "abc"}) == [%Binary.KeyValue{key: "trace_id", value: "abc"}]
    end

    test "stringifies atom keys and non-binary values" do
      result = Protocol.to_key_value_list(%{:retries => 3, "flag" => true})

      assert Enum.sort_by(result, & &1.key) == [
               %Binary.KeyValue{key: "flag", value: "true"},
               %Binary.KeyValue{key: "retries", value: "3"}
             ]
    end
  end

  ## Helpers

  defp decode_stream(data, max_frame_size \\ Protocol.default_max_frame_size()) do
    Protocol.decode_stream(<<>>, data, max_frame_size)
  end

  defp buffered({head, pending, _size}), do: :erlang.iolist_to_binary([head | pending])
  defp buffered(binary) when is_binary(binary), do: binary

  defp feed(chunks) do
    Enum.reduce_while(chunks, {:ok, [], <<>>}, fn chunk, {:ok, commands, buffer} ->
      case Protocol.decode_stream(buffer, chunk, Protocol.default_max_frame_size()) do
        {:ok, new_commands, rest} -> {:cont, {:ok, commands ++ new_commands, rest}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp chunk_every(binary, size) when byte_size(binary) <= size, do: [binary]

  defp chunk_every(binary, size) do
    <<head::bytes-size(^size), rest::binary>> = binary

    [head | chunk_every(rest, size)]
  end

  defp commands_with_id(id) do
    unset = :binary.copy(<<0xFF>>, 9) <> <<1>>
    delivery = <<8, 1, 18, byte_size(id), id::binary>>
    receipt = <<8, 1, 16, 2, 26, byte_size(id), id::binary, 32, unset::binary>>

    [<<8, 9, 74, byte_size(delivery), delivery::binary>>, <<8, 7, 58, byte_size(receipt), receipt::binary>>]
  end

  defp receipt_with_highest(highest) do
    receipt = <<8, 1, 16, 2, 26, 4, 8, 3, 16, 4, 32, highest::binary>>
    <<8, 7, 58, byte_size(receipt), receipt::binary>>
  end

  defp frame_base_command(base_command) do
    base_command |> BaseCommand.encode() |> command_only_frame()
  end

  defp command_only_frame(command) do
    size = byte_size(command)

    <<size + 4::32, size::32, command::binary>>
  end

  defp raw_message_frame(command, metadata, payload) do
    command_size = byte_size(command)
    checksummed = <<byte_size(metadata)::32, metadata::binary, payload::binary>>
    message_part = <<@magic_message::16, :crc32cer.nif(checksummed)::32, checksummed::binary>>

    <<4 + command_size + byte_size(message_part)::32, command_size::32, command::binary, message_part::binary>>
  end

  defp corrupt_broker_entry_metadata(
         <<total_size::32, command_size::32, command::bytes-size(command_size), @magic_broker_entry::16, size::32,
           _broker_metadata::bytes-size(size), rest::binary>>
       ) do
    garbage = :binary.copy(<<255>>, size)

    <<total_size::32, command_size::32, command::binary, @magic_broker_entry::16, size::32, garbage::binary,
      rest::binary>>
  end

  defp rest_of(<<_total_size::32, size::32, _command::bytes-size(size), rest::binary>>), do: rest

  defp truncations(frame) do
    for length <- 0..(byte_size(frame) - 1), do: binary_part(frame, 0, length)
  end

  defp bit_flips(frame) do
    for offset <- 0..(byte_size(frame) - 1) do
      <<head::bytes-size(^offset), byte, tail::binary>> = frame

      <<head::binary, Bitwise.bxor(byte, 0xFF), tail::binary>>
    end
  end

  defp schema_command_types do
    BaseCommand.Type.__message_props__().field_props
    |> Map.values()
    |> Enum.map(& &1.name_atom)
  end

  defp schema_oneof_for(type) do
    tag = BaseCommand.Type.value(type)
    props = Map.fetch!(BaseCommand.__message_props__().field_props, tag)

    {props.name_atom, props.type}
  end

  defp sample_command(module) do
    fields =
      for {_tag, props} <- module.__message_props__().field_props,
          props.required?,
          into: %{},
          do: {props.name_atom, sample_value(props)}

    struct!(module, fields)
  end

  defp sample_value(%{enum?: true, type: {:enum, enum}}) do
    enum.__message_props__().field_props |> Map.values() |> List.first() |> Map.fetch!(:name_atom)
  end

  defp sample_value(%{embedded?: true, type: module}), do: sample_command(module)
  defp sample_value(%{type: type}) when type in [:string, :bytes], do: "x"
  defp sample_value(%{type: :bool}), do: true
  defp sample_value(%{type: type}) when type in [:double, :float], do: 1.0
  defp sample_value(_props), do: 1

  defp message_frame(command, metadata, payload, opts \\ []) do
    command_binary = BaseCommand.encode(%BaseCommand{type: :MESSAGE, message: command})

    command_size = byte_size(command_binary)

    metadata_encoded = Binary.MessageMetadata.encode(metadata)
    metadata_size = byte_size(metadata_encoded)
    checksummed = <<metadata_size::32, metadata_encoded::binary, payload::binary>>

    message_part =
      if Keyword.get(opts, :checksum, true) do
        <<@magic_message::16, :crc32cer.nif(checksummed)::32, checksummed::binary>>
      else
        checksummed
      end

    message_part =
      case Keyword.get(opts, :broker_entry_metadata) do
        nil ->
          message_part

        broker_entry_metadata ->
          encoded = Binary.BrokerEntryMetadata.encode(broker_entry_metadata)
          <<@magic_broker_entry::16, byte_size(encoded)::32, encoded::binary, message_part::binary>>
      end

    total_size = 4 + command_size + byte_size(message_part)

    <<total_size::32, command_size::32, command_binary::binary, message_part::binary>>
  end
end
