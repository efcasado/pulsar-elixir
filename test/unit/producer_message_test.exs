defmodule Pulsar.Producer.MessageTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Message
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Metadata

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
  end

  describe "encode/3" do
    test "encodes the options of a message that can join a batch" do
      assert %{batch?: true} = message = Message.encode("payload", Message.prepare(@opts), true)

      metadata = Binary.SingleMessageMetadata.decode(message.encoded)
      assert metadata.payload_size == 7
      assert Enum.sort_by(metadata.properties, & &1.key) == @properties
      assert {metadata.partition_key, metadata.ordering_key, metadata.event_time} == {"tenant-1", <<255>>, @event_time}
      assert {message.partition_key, message.ordering_key} == {"tenant-1", <<255>>}
    end

    test "encodes the options of a message published on its own" do
      assert %{batch?: false} = message = Message.encode("payload", Message.prepare(@opts), false)

      metadata = Metadata.Options.decode(message.encoded)
      assert Enum.sort_by(metadata.properties, & &1.key) == @properties
      assert {metadata.partition_key, metadata.ordering_key, metadata.event_time} == {"tenant-1", <<255>>, @event_time}
      assert metadata.deliver_at_time == nil
      assert {message.partition_key, message.ordering_key} == {"tenant-1", <<255>>}
    end

    test "never batches a delayed message" do
      for batching? <- [true, false], time <- [0, -1, @event_time] do
        assert %{batch?: false, encoded: encoded} = Message.encode("payload", [deliver_at_time: time], batching?)
        assert Metadata.Options.decode(encoded).deliver_at_time == time
      end
    end

    test "leaves out the options that are absent" do
      for opts <- [[], [properties: nil, partition_key: nil]] do
        assert Message.encode("payload", opts, false).encoded == ""

        assert "payload" |> Message.encode(opts, true) |> Map.fetch!(:encoded) |> Binary.SingleMessageMetadata.decode() ==
                 %Binary.SingleMessageMetadata{payload_size: 7}
      end
    end

    test "refuses an option that cannot be encoded" do
      for {option, value} <- [
            partition_key: <<255>>,
            partition_key: String.duplicate("a", 20) <> <<255>>,
            partition_key: 1,
            ordering_key: 1,
            properties: %{<<255>> => "value"},
            properties: %{"key" => <<255>>},
            event_time: -1,
            event_time: 2 ** 64,
            event_time: ~U[1969-12-31 23:59:59Z],
            event_time: "2030",
            deliver_at_time: 2 ** 63
          ],
          batching? <- [true, false] do
        opts = Message.prepare([{option, value}])
        assert_raise ArgumentError, ~r/##{option}: /, fn -> Message.encode("payload", opts, batching?) end
      end

      assert %{partition_key: "clé 🔑"} = Message.encode("payload", [partition_key: "clé 🔑"], false)
    end

    test "does not keep a large binary that a key is a slice of" do
      slice = "k" |> String.duplicate(100_000) |> binary_part(0, 100)

      for batching? <- [true, false] do
        message = Message.encode("payload", [partition_key: slice, ordering_key: slice], batching?)

        for key <- [message.partition_key, message.ordering_key] do
          assert key == slice
          assert :binary.referenced_byte_size(key) == 100
        end
      end
    end
  end
end
