defmodule Pulsar.Producer.MessageTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Message
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @opts [
    properties: %{"größe" => "∞", retries: 3},
    partition_key: "tenant-1",
    ordering_key: <<255>>,
    event_time: 1_893_456_000_000
  ]
  @properties [%Binary.KeyValue{key: "größe", value: "∞"}, %Binary.KeyValue{key: "retries", value: "3"}]
  @event_time 1_893_456_000_000

  test "names a batched message's options as a SingleMessageMetadata does" do
    assert %{batch?: true, partition_key: "tenant-1", ordering_key: <<255>>, fields: fields} =
             Message.encode(@opts, true)

    decoded = decode(Binary.SingleMessageMetadata, fields, %Binary.SingleMessageMetadata{payload_size: 7})

    assert Enum.sort_by(decoded.properties, & &1.key) == @properties

    assert {decoded.partition_key, decoded.ordering_key, decoded.event_time} == {"tenant-1", <<255>>, @event_time}
    assert decoded.payload_size == 7
  end

  test "names the options of a message published on its own as a MessageMetadata does" do
    assert %{batch?: false, partition_key: "tenant-1", ordering_key: <<255>>, fields: fields} =
             Message.encode(@opts, false)

    decoded = decode(Binary.MessageMetadata, fields, message_metadata())

    assert Enum.sort_by(decoded.properties, & &1.key) == @properties
    assert {decoded.partition_key, decoded.ordering_key, decoded.event_time} == {"tenant-1", <<255>>, @event_time}
    assert decoded.deliver_at_time == nil
  end

  test "never batches a delayed message" do
    for batching? <- [true, false], time <- [0, -1, @event_time] do
      assert %{batch?: false, fields: fields} = Message.encode([deliver_at_time: time], batching?)
      assert decode(Binary.MessageMetadata, fields, message_metadata()).deliver_at_time == time
    end
  end

  test "encodes nothing for options that are absent" do
    for batching? <- [true, false], opts <- [[], [event_time: 0, properties: %{}, partition_key: nil]] do
      assert Message.encode(opts, batching?) ==
               %{fields: <<>>, batch?: batching?, partition_key: nil, ordering_key: nil}
    end
  end

  defp message_metadata, do: %Binary.MessageMetadata{producer_name: "producer", sequence_id: 1, publish_time: 1}

  defp decode(module, fields, worker_fields), do: module.decode(module.encode(worker_fields) <> fields)
end
