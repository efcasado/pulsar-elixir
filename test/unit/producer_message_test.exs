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

  describe "prepare/1" do
    test "turns :deliver_after into a delivery time" do
      earliest = System.system_time(:millisecond) + 60_000

      for opts <- [[deliver_after: 60_000], [deliver_at_time: nil, deliver_after: 60_000]] do
        assert [deliver_at_time: time] = Message.prepare(opts)
        assert time in earliest..(System.system_time(:millisecond) + 60_000)
      end
    end

    test "keeps a :deliver_at_time given alongside :deliver_after" do
      assert Message.prepare(deliver_at_time: 1_234, deliver_after: 60_000) == [deliver_at_time: 1_234]
    end

    test "turns a DateTime into milliseconds" do
      for option <- [:event_time, :deliver_at_time] do
        assert Message.prepare([{option, ~U[2030-01-01 00:00:00Z]}]) == [{option, @event_time}]
      end
    end

    test "refuses a :deliver_after that is not a number of milliseconds" do
      assert_raise ArgumentError, ~r/:deliver_after must be an integer/, fn -> Message.prepare(deliver_after: "5s") end
    end

    test "refuses a key or property that is not valid UTF-8" do
      for {option, value} <- [
            partition_key: <<255>>,
            partition_key: String.duplicate("a", 20) <> <<255>>,
            properties: %{<<255>> => "value"},
            properties: %{"key" => <<255>>}
          ] do
        assert_raise ArgumentError, ~r/:#{option} must be valid UTF-8/, fn -> Message.prepare([{option, value}]) end
      end

      assert Message.prepare(partition_key: "clé 🔑") == [partition_key: "clé 🔑"]
    end

    test "turns properties into strings" do
      assert [properties: properties] = Message.prepare(properties: %{"größe" => "∞", atom: 1})
      assert Enum.sort(properties) == [{"atom", "1"}, {"größe", "∞"}]
    end

    test "refuses a time that is out of range" do
      for {option, value} <- [
            event_time: -1,
            event_time: 2 ** 64,
            event_time: ~U[1969-12-31 23:59:59Z],
            event_time: "2030",
            deliver_at_time: 2 ** 63
          ] do
        assert_raise ArgumentError, ~r/invalid :#{option}/, fn -> Message.prepare([{option, value}]) end
      end
    end
  end

  test "names a batched message's options as a SingleMessageMetadata does" do
    assert %{batch?: true, partition_key: "tenant-1", ordering_key: <<255>>, fields: fields} =
             @opts |> Message.prepare() |> Message.encode(true)

    decoded = decode(Binary.SingleMessageMetadata, fields, %Binary.SingleMessageMetadata{payload_size: 7})

    assert Enum.sort_by(decoded.properties, & &1.key) == @properties

    assert {decoded.partition_key, decoded.ordering_key, decoded.event_time} == {"tenant-1", <<255>>, @event_time}
    assert decoded.payload_size == 7
  end

  test "names the options of a message published on its own as a MessageMetadata does" do
    assert %{batch?: false, partition_key: "tenant-1", ordering_key: <<255>>, fields: fields} =
             @opts |> Message.prepare() |> Message.encode(false)

    decoded = decode(Binary.MessageMetadata, fields, message_metadata())

    assert Enum.sort_by(decoded.properties, & &1.key) == @properties
    assert {decoded.partition_key, decoded.ordering_key, decoded.event_time} == {"tenant-1", <<255>>, @event_time}
    assert decoded.deliver_at_time == nil
  end

  test "encodes properties of any length" do
    for name_size <- [1, 127, 128], value_size <- [0, 60, 127, 128, 20_000] do
      {name, value} = {String.duplicate("n", name_size), String.duplicate("v", value_size)}
      assert %{fields: fields} = [properties: %{name => value}] |> Message.prepare() |> Message.encode(false)

      assert decode(Binary.MessageMetadata, fields, message_metadata()).properties ==
               [%Binary.KeyValue{key: name, value: value}]
    end
  end

  test "never batches a delayed message" do
    for batching? <- [true, false], time <- [0, -1, @event_time] do
      assert %{batch?: false, fields: fields} = Message.encode([deliver_at_time: time], batching?)
      assert decode(Binary.MessageMetadata, fields, message_metadata()).deliver_at_time == time
    end
  end

  test "encodes nothing for options that are absent" do
    for batching? <- [true, false], opts <- [[], [event_time: 0, properties: %{}, partition_key: nil]] do
      assert opts |> Message.prepare() |> Message.encode(batching?) ==
               %{fields: <<>>, batch?: batching?, partition_key: nil, ordering_key: nil}
    end
  end

  defp message_metadata, do: %Binary.MessageMetadata{producer_name: "producer", sequence_id: 1, publish_time: 1}

  defp decode(module, fields, worker_fields), do: module.decode(module.encode(worker_fields) <> fields)
end
