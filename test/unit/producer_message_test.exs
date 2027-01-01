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

      assert Enum.sort_by(properties, & &1.key) ==
               [%Binary.KeyValue{key: "atom", value: "1"}, %Binary.KeyValue{key: "größe", value: "∞"}]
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

  describe "metadata/2" do
    test "holds the options of a message that can join a batch" do
      assert %Binary.SingleMessageMetadata{} = metadata = @opts |> Message.prepare() |> Message.metadata(true)

      assert Enum.sort_by(metadata.properties, & &1.key) == @properties
      assert {metadata.partition_key, metadata.ordering_key, metadata.event_time} == {"tenant-1", <<255>>, @event_time}
    end

    test "holds the options of a message published on its own" do
      assert %Binary.MessageMetadata{} = metadata = @opts |> Message.prepare() |> Message.metadata(false)

      assert Enum.sort_by(metadata.properties, & &1.key) == @properties
      assert {metadata.partition_key, metadata.ordering_key, metadata.event_time} == {"tenant-1", <<255>>, @event_time}
      assert metadata.deliver_at_time == nil
    end

    test "never batches a delayed message" do
      for batching? <- [true, false], time <- [0, -1, @event_time] do
        assert %Binary.MessageMetadata{deliver_at_time: ^time} = Message.metadata([deliver_at_time: time], batching?)
      end
    end

    test "leaves out the options that are absent" do
      for opts <- [[], [properties: nil, partition_key: nil]] do
        assert Message.metadata(opts, true) == %Binary.SingleMessageMetadata{}
        assert Message.metadata(opts, false) == %Binary.MessageMetadata{}
      end
    end

    test "does not keep a large binary that a key or property is a slice of" do
      large = String.duplicate("k", 100_000)
      slice = binary_part(large, 0, 100)
      opts = Message.prepare(partition_key: slice, ordering_key: slice, properties: %{slice => slice})

      for batching? <- [true, false] do
        %{properties: [property]} = metadata = Message.metadata(opts, batching?)

        for kept <- [metadata.partition_key, metadata.ordering_key, property.key, property.value] do
          assert kept == slice
          assert :binary.referenced_byte_size(kept) == 100
        end
      end
    end
  end
end
