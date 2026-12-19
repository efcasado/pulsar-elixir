defmodule Pulsar.Integration.Consumer.BatchAckTest do
  use Pulsar.Test.Case, async: true

  @batch ["msg-1", "msg-2", "msg-3", "msg-4", "msg-5"]

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "consumer-batch-ack-test")}
  end

  # Leaves part of a batch unacknowledged, the way a consumer dying mid-entry would.
  defmodule PartialAckConsumer do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(opts, _context) do
      {:ok, %{notify_pid: Keyword.fetch!(opts, :notify_pid), ack: Keyword.fetch!(opts, :ack)}}
    end

    def handle_message(message, state) do
      send(state.notify_pid, {:received, message.payload})

      if state.ack == :all or message.payload in state.ack do
        {:ok, state}
      else
        {:noreply, state}
      end
    end
  end

  test "acking one message of a batch does not acknowledge the rest of its entry", %{topic: base_topic} do
    topic = base_topic <> "-partial"
    subscription = "partial-sub"
    :ok = produce_one_batch(topic, "partial")

    consumer = start_consumer(topic, subscription, ack: ["msg-1"])
    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    # The entry is redelivered whole, so the acked message comes back with its siblings.
    _consumer = start_consumer(topic, subscription, ack: :all)
    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
  end

  test "batch index acks redeliver only the messages that were not acked", %{topic: base_topic} do
    topic = base_topic <> "-index"
    subscription = "index-sub"
    :ok = produce_one_batch(topic, "index")

    consumer =
      start_consumer(topic, subscription, [ack: ["msg-1", "msg-3"]],
        batch_index_ack_enabled: true,
        ack_flush_interval_ms: 60_000
      )

    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    _consumer = start_consumer(topic, subscription, [ack: :all], batch_index_ack_enabled: true)
    for payload <- ["msg-2", "msg-4", "msg-5"], do: assert_receive({:received, ^payload}, 10_000)
    refute_receive {:received, _}, 2_000
  end

  test "a redelivered entry costs only the messages that were not acked", %{topic: base_topic} do
    topic = base_topic <> "-index-permits"
    subscription = "index-permits-sub"
    :ok = produce_one_batch(topic, "index-permits")

    consumer = start_consumer(topic, subscription, [ack: ["msg-1"]], batch_index_ack_enabled: true)
    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    _consumer =
      start_consumer(topic, subscription, [ack: :all],
        batch_index_ack_enabled: true,
        flow_policy: {Pulsar.Test.Support.Flow, :report, [self()]}
      )

    for payload <- tl(@batch), do: assert_receive({:received, ^payload}, 10_000)

    assert_receive {:permits, %{consumed: 4, outstanding: 96}}
    assert System.consumer_stats(topic, subscription)["availablePermits"] == 96
  end

  test "batch index acks of several messages of one entry in one call count each message once", %{topic: base_topic} do
    topic = base_topic <> "-index-together"
    subscription = "index-together-sub"
    :ok = produce_one_batch(topic, "index-together")

    # The broker counts a consumer's unacked messages only on shared subscriptions.
    {:ok, _consumer} =
      Pulsar.Consumer.start(topic, subscription, Pulsar.Test.Support.DummyConsumer,
        client: @client,
        initial_position: :earliest,
        subscription_type: :shared,
        ack_buffer_size: 1,
        batch_index_ack_enabled: true,
        init_args: [forward_to: self(), manual_ack: true]
      )

    assert_receive {:consumer, worker, %{payload: "msg-1"} = first}, 10_000
    assert_receive {:consumer, ^worker, %{payload: "msg-3"} = third}, 10_000
    :ok = Pulsar.Consumer.ack(worker, [first.message_id, third.message_id])

    # Racy: the broker updates its count once the ack is persisted, which nothing here awaits.
    assert System.consumer_stats(topic, subscription)["unackedMessages"] == length(@batch) - 2
  end

  # The second consumer never acks msg-1, so every ack it sends re-asserts msg-1 as outstanding.
  # The entry only clears if the broker ands those sets into what it has already deleted.
  test "batch index acks clear the entry once every message has been acked, across consumers", %{topic: base_topic} do
    topic = base_topic <> "-index-complete"
    subscription = "index-complete-sub"
    :ok = produce_one_batch(topic, "index-complete")

    consumer = start_consumer(topic, subscription, [ack: ["msg-1"]], batch_index_ack_enabled: true)
    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    consumer = start_consumer(topic, subscription, [ack: :all], batch_index_ack_enabled: true)
    for payload <- tl(@batch), do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    _consumer = start_consumer(topic, subscription, [ack: :all], batch_index_ack_enabled: true)
    refute_receive {:received, _payload}, 3_000
  end

  test "acking every message of a batch acknowledges its entry", %{topic: base_topic} do
    topic = base_topic <> "-complete"
    subscription = "complete-sub"
    :ok = produce_one_batch(topic, "complete")

    consumer = start_consumer(topic, subscription, ack: :all)
    for payload <- @batch, do: assert_receive({:received, ^payload}, 10_000)
    :ok = Pulsar.Consumer.stop(consumer, client: @client)

    _consumer = start_consumer(topic, subscription, ack: :all)
    refute_receive {:received, _payload}, 3_000
  end

  ## Helpers

  # One batch, so all five messages share a single entry.
  defp produce_one_batch(topic, name) do
    :ok = System.create_topic(topic)

    {:ok, producer} =
      Pulsar.Producer.start(topic,
        client: @client,
        name: "#{name}-producer",
        batch_enabled: true,
        batch_size: length(@batch),
        flush_interval: 30_000
      )

    :ok = Pulsar.Producer.await_ready(producer)

    results =
      @batch
      |> Enum.map(fn payload -> Task.async(fn -> Pulsar.Producer.send(producer, payload) end) end)
      |> Task.await_many(10_000)

    assert Enum.all?(results, &match?({:ok, _}, &1))

    :ok
  end

  defp start_consumer(topic, subscription, init_args, consumer_opts \\ []) do
    {:ok, consumer} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        PartialAckConsumer,
        [
          client: @client,
          initial_position: :earliest,
          init_args: [notify_pid: self()] ++ init_args
        ] ++ consumer_opts
      )

    :ok = Pulsar.Consumer.await_ready(consumer)

    consumer
  end
end
