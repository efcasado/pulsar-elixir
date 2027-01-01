defmodule Pulsar.MessageTest do
  use ExUnit.Case, async: true

  alias Pulsar.Message
  alias Pulsar.Protocol.Binary.Pulsar.Proto.CommandMessage
  alias Pulsar.Protocol.Binary.Pulsar.Proto.KeyValue
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageMetadata
  alias Pulsar.Protocol.Binary.Pulsar.Proto.SingleMessageMetadata

  doctest Message

  # A corrupt frame's batch count was in the metadata that failed validation, so it cannot
  # be counted; crediting fewer permits than the broker charged stalls the consumer.
  test "num_broker_messages/1 counts an invalid message as one permit" do
    assert Message.num_broker_messages(%Message{validation_error: :checksum_mismatch}) == 1
  end

  test "num_broker_messages/1 preserves a decoded batch count for size corruption" do
    message = %Message{
      validation_error: :uncompressed_size_corruption,
      raw: %{metadata: %{num_messages_in_batch: 3}}
    }

    assert Message.num_broker_messages(message) == 3
  end

  test "num_broker_messages/1 preserves a batch count when its framing is unreadable" do
    message = %Message{
      validation_error: :batch_deserialization_failed,
      raw: %{metadata: %{num_messages_in_batch: 3}}
    }

    assert Message.num_broker_messages(message) == 3
  end

  test "num_broker_messages/1 preserves decoded batch counts for future validation reasons" do
    message = %Message{
      validation_error: :future_validation_error,
      raw: %{metadata: %{num_messages_in_batch: 3}}
    }

    assert Message.num_broker_messages(message) == 3
  end

  test "an incomplete chunked message is invalid with its cause kept in chunk metadata" do
    message = %Message{
      validation_error: :incomplete_chunked_message,
      chunk_metadata: %{chunked: true, complete: false, error: :expired}
    }

    refute Message.valid?(message)
    refute Message.complete?(message)
    assert message.chunk_metadata.error == :expired
  end

  test "valid?/1 rejects an incomplete chunk even if a caller omitted its validation error" do
    message = %Message{chunk_metadata: %{chunked: true, complete: false, error: :expired}}

    refute Message.valid?(message)
  end

  # The point of the accessors: the same question has one answer whether the broker delivered
  # the message on its own, inside a batch, or split across chunks.
  describe "accessors across delivery shapes" do
    # Built from the generated structs rather than plain maps, so an unset field carries
    # whatever proto2 decodes it to, which is what the fallback has to recognise.
    defp metadata(overrides) do
      struct(
        %MessageMetadata{
          producer_name: "orders-api",
          sequence_id: 1,
          publish_time: 1_700_000_000_000
        },
        overrides
      )
    end

    defp entry(overrides), do: struct(%SingleMessageMetadata{payload_size: 3}, overrides)

    defp properties(pairs), do: Enum.map(pairs, fn {key, value} -> %KeyValue{key: key, value: value} end)

    test "reads a plain message from its metadata" do
      message = %Message{raw: %{metadata: metadata(partition_key: "user-1"), single_metadata: nil}}

      assert Message.producer_name(message) == "orders-api"
      assert Message.publish_time(message) == 1_700_000_000_000
      assert Message.key(message) == "user-1"
    end

    test "prefers a batch entry's own key, properties and event time" do
      message = %Message{
        raw: %{
          metadata: metadata(partition_key: "batch", properties: properties(%{"from" => "batch"})),
          single_metadata:
            entry(
              partition_key: "entry",
              event_time: 42,
              properties: properties(%{"from" => "entry"})
            )
        }
      }

      assert Message.key(message) == "entry"
      assert Message.event_time(message) == 42
      assert Message.properties(message) == %{"from" => "entry"}
      # producer and publish time are per broker message, so they stay on the outer metadata
      assert Message.producer_name(message) == "orders-api"
    end

    # proto2 renders an unset event time as 0, which has to fall through to the message that
    # carried the batch. The keys and properties do not: the carrying message has the batch's
    # first message's, as the Java client and this producer write it, and the Java client reads
    # a batch entry that sets none as having none.
    test "falls back to the carrying message for the event time only" do
      message = %Message{
        raw: %{
          metadata:
            metadata(
              partition_key: "batch",
              ordering_key: "ordered",
              event_time: 1_699_999_999_000,
              properties: properties(%{"trace-id" => "abc"})
            ),
          single_metadata: entry([])
        }
      }

      assert Message.key(message) == nil
      assert Message.ordering_key(message) == nil
      assert Message.event_time(message) == 1_699_999_999_000
      assert Message.properties(message) == %{}
    end

    test "reads a chunked message as one message rather than a list" do
      chunk = metadata(partition_key: "user-9")
      message = %Message{raw: %{metadata: [chunk, chunk, chunk], single_metadata: []}}

      assert Message.producer_name(message) == "orders-api"
      assert Message.key(message) == "user-9"
      assert Message.properties(message) == %{}
    end

    test "answers nil rather than raising for an invalid message with no metadata" do
      message = %Message{validation_error: :checksum_mismatch, raw: %{metadata: nil, single_metadata: nil}}

      assert Message.producer_name(message) == nil
      assert Message.key(message) == nil
      assert Message.event_time(message) == nil
      assert Message.properties(message) == %{}
    end
  end

  test "redelivery_count/1 is 0 when the broker sent none" do
    command = %CommandMessage{consumer_id: 1}

    assert Message.redelivery_count(%Message{raw: %{command: command}}) == 0
    assert Message.redelivery_count(%Message{raw: %{command: [command, %{command | redelivery_count: 2}]}}) == 2
  end

  describe "message_id_string/1" do
    defp message_id(overrides \\ []) do
      struct(%MessageIdData{ledgerId: 7, entryId: 42, partition: -1, batch_index: -1}, overrides)
    end

    defp id_string(message_id), do: Message.message_id_string(%Message{message_id: message_id})

    test "prints an unbatched id on a non-partitioned topic" do
      assert id_string(message_id()) == "7:42:-1"
      assert id_string(message_id(partition: nil, batch_index: nil)) == "7:42:-1"
    end

    test "carries the partition of a partitioned topic" do
      assert id_string(message_id(partition: 3)) == "7:42:3"
    end

    # Every entry of a batch shares one ledger and entry id, so without the index the string
    # would name the batch rather than the message.
    test "tells two entries of the same batch apart" do
      ids = Enum.map(0..1, &id_string(message_id(batch_index: &1)))

      assert ids == ["7:42:-1:0", "7:42:-1:1"]
    end

    # A chunked message carries one id per chunk; the first is where it began.
    test "answers for the chunk a chunked message began at" do
      assert id_string([message_id(), message_id(entryId: 43)]) == "7:42:-1"
    end

    test "answers nil when there is no id" do
      assert id_string(nil) == nil
      assert id_string([]) == nil
    end
  end
end
