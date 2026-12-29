defmodule Pulsar.Consumer.SubscriptionTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Subscription
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @opts [
    topic: "persistent://public/default/orders-partition-2",
    base_topic: "persistent://public/default/orders",
    partition: 2,
    name: "orders-order-service-partition-2-1",
    subscription_name: "order-service",
    subscription_type: :key_shared,
    initial_position: :earliest,
    durable: true,
    force_create_topic: false,
    read_compacted: true,
    batch_index_ack_enabled: false,
    ack_type: :individual,
    # Not a consumer's state, so the worker leaves it out.
    startup_timeout: 1_000
  ]

  describe "init/2" do
    test "carries the options across and identifies the consumer" do
      worker = Subscription.init(Worker, Keyword.put(@opts, :schema, type: :String))

      assert %Worker{topic: "persistent://public/default/orders-partition-2", partition: 2} = worker
      assert worker.consumer_name == "orders-order-service-partition-2-1"
      assert is_integer(worker.consumer_id)
      assert worker.acks.ack_type == :individual
      assert worker.schema.type == :String
      refute Map.has_key?(worker, :startup_timeout)
    end

    test "gives each worker its own consumer id" do
      refute Subscription.init(Worker, @opts).consumer_id == Subscription.init(Worker, @opts).consumer_id
    end

    test "refuses an invalid schema" do
      assert_raise ArgumentError, ~r/invalid schema/, fn ->
        Subscription.init(Worker, Keyword.put(@opts, :schema, type: :NotAType))
      end
    end
  end

  describe "command/2" do
    test "subscribes the worker as its options say" do
      worker = Subscription.init(Worker, Keyword.put(@opts, :schema, type: :String))

      assert %Binary.CommandSubscribe{
               topic: "persistent://public/default/orders-partition-2",
               subscription: "order-service",
               subType: :Key_Shared,
               consumer_id: consumer_id,
               consumer_name: "orders-order-service-partition-2-1",
               initialPosition: :Earliest,
               durable: true,
               force_topic_creation: false,
               read_compacted: true,
               schema: %Binary.Schema{type: :String},
               keySharedMeta: nil,
               metadata: []
             } = Subscription.command(worker)

      assert consumer_id == worker.consumer_id
    end

    test "subscribes from the latest message, without a schema" do
      worker = Subscription.init(Worker, Keyword.put(@opts, :initial_position, :latest))

      assert %Binary.CommandSubscribe{initialPosition: :Latest, schema: nil} = Subscription.command(worker)
    end

    test "keeps a non-default durable flag" do
      worker = Subscription.init(Worker, Keyword.put(@opts, :durable, false))

      assert %Binary.CommandSubscribe{durable: false} = Subscription.command(worker)
    end

    test "sets the fields a worker adds on top" do
      worker = Subscription.init(Worker, @opts)
      metadata = [%Binary.KeyValue{key: "k", value: "v"}]

      assert %Binary.CommandSubscribe{metadata: ^metadata, consumer_id: consumer_id} =
               Subscription.command(worker, metadata: metadata)

      assert consumer_id == worker.consumer_id
    end
  end

  describe "command/2 marks a segment's worker as managed by the scalable path" do
    @marker [%Binary.KeyValue{key: "__pulsar.v5.managed", value: "true"}]

    test "on a legacy segment, which wraps a regular topic" do
      worker = Subscription.init(Worker, Keyword.merge(@opts, partition: nil, segment: 2))
      assert Subscription.command(worker).metadata == @marker
    end

    test "on no other topic" do
      segment = Keyword.merge(@opts, topic: "segment://public/default/orders/0000-ffff-2", partition: nil, segment: 2)

      assert Subscription.command(Subscription.init(Worker, segment)).metadata == []
      assert Subscription.command(Subscription.init(Worker, @opts)).metadata == []
    end
  end

  describe "attempt/3" do
    # An unknown client, so that no broker is ever reached.
    setup do
      %{worker: Subscription.init(Worker, Keyword.put(@opts, :client, :no_such_client))}
    end

    test "asks again after a backoff, rather than giving up", %{worker: worker} do
      assert {:retry, wait} = Subscription.attempt(worker, [], 0)
      assert wait in 1..100
    end

    test "warns once the failure has lasted, and goes on asking", %{worker: worker} do
      log =
        ExUnit.CaptureLog.capture_log([level: :warning], fn ->
          assert {:retry, wait} = Subscription.attempt(worker, [], 30_000)
          assert wait > 30_000
        end)

      assert log =~ "Consumer for #{worker.topic} cannot subscribe to order-service"
    end
  end

  test "ack_command/3 acknowledges as the worker's acknowledgements are configured" do
    worker = Subscription.init(Worker, Keyword.put(@opts, :ack_type, :cumulative))
    id = %Binary.MessageIdData{ledgerId: 1, entryId: 2}

    assert %Binary.CommandAck{
             consumer_id: consumer_id,
             ack_type: :Cumulative,
             message_id: [^id],
             validation_error: nil
           } = Subscription.ack_command(worker, [id], nil)

    assert consumer_id == worker.consumer_id
  end
end
