defmodule Pulsar.Integration.Consumer.ScalableStreamTest do
  use Pulsar.Test.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer
  alias Pulsar.Consumer.StreamWorker
  alias Pulsar.Test.Support.DummyConsumer

  @draining [:pulsar, :consumer, :segment, :draining]
  @receive_timeout 30_000
  @quiet_period 1_000

  @tag telemetry_listen: [@draining]
  test "shares a segment with a second consumer once the first acknowledges what it was delivered",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-rebalance", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", [manual_ack: true], name: :first)
    assert_receive {:consumer_started, exclusive_worker, %{segment: 0, subscription_type: :exclusive}}, @receive_timeout
    publish(topic, [{"key", "before-rebalance"}])
    assert_receive {:consumer, ^exclusive_worker, %{payload: "before-rebalance"} = unacknowledged}, @receive_timeout
    ref = Process.monitor(exclusive_worker)

    start_consumer(topic, "test", [manual_ack: true], name: :second)

    assert_receive {:telemetry_event,
                    %{event: @draining, measurements: %{pending: 1}, metadata: %{worker: ^exclusive_worker}}},
                   @receive_timeout

    refute_receive {:consumer_started, _worker, %{subscription_type: :key_shared}}, @quiet_period

    :ok = Consumer.ack(exclusive_worker, unacknowledged.message_id)
    assert_receive {:DOWN, ^ref, :process, ^exclusive_worker, :shutdown}, @receive_timeout
    assert_receive {:consumer_started, shared_worker_1, %{segment: 0, subscription_type: :key_shared}}, @receive_timeout
    assert_receive {:consumer_started, shared_worker_2, %{segment: 0, subscription_type: :key_shared}}, @receive_timeout
    refute shared_worker_1 == shared_worker_2

    publish(topic, [{"key", "first"}, {"key", "second"}])
    assert_receive {:consumer, worker, first}, @receive_timeout
    assert_receive {:consumer, ^worker, second}, @receive_timeout

    assert worker in [shared_worker_1, shared_worker_2]
    assert {first.payload, second.payload} == {"first", "second"}
    assert :ok = Consumer.ack(worker, second.message_id)
    refute_receive {:consumer, _worker, %{payload: "before-rebalance"}}, @quiet_period
  end

  test "drains a sealed segment before delivering its successor's messages for the same key", %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-split", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", manual_ack: true)
    assert_receive {:consumer_started, predecessor, %{segment: 0, subscription_type: :exclusive}}, @receive_timeout
    publish(topic, [{"key", "before-split"}])
    assert_receive {:consumer, ^predecessor, %{payload: "before-split"} = before_split}, @receive_timeout

    :ok = System.split_scalable_segment(topic, 0)
    publish(topic, [{"key", "after-split"}])
    refute_receive {:consumer, _worker, %{payload: "after-split"}}, @quiet_period

    :ok = Consumer.ack(predecessor, before_split.message_id)
    assert_receive {:consumer, successor, %{payload: "after-split"} = after_split}, @receive_timeout
    refute successor == predecessor
    assert :ok = Consumer.ack(successor, after_split.message_id)
  end

  test "drains every partition of a migrated topic before delivering from the segments that replaced them",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-migrated")
    scalable_topic = System.topic(namespace, "scalable-stream-migrated", "topic")
    partition_0 = System.topic(namespace, "scalable-stream-migrated-partition-0")
    partition_1 = System.topic(namespace, "scalable-stream-migrated-partition-1")
    lower_segment = System.topic(namespace, "scalable-stream-migrated/0000-7fff-2", "segment")
    :ok = System.create_topic(topic, 2)
    publish(topic, [{"msg-1", "msg-1 before migration"}, {"msg-5", "msg-5 before migration"}])
    :ok = System.migrate_topic(topic)
    publish(scalable_topic, [{"msg-1", "msg-1 after migration"}, {"msg-5", "msg-5 after migration"}])

    start_consumer(scalable_topic, "test", manual_ack: true)
    assert_receive {:consumer, partition_0_worker, %{payload: "msg-1 before migration"} = msg_1}, @receive_timeout
    assert_receive {:consumer, partition_1_worker, %{payload: "msg-5 before migration"} = msg_5}, @receive_timeout
    assert_received {:consumer_started, ^partition_0_worker, %{topic: ^partition_0, segment: 0}}
    assert_received {:consumer_started, ^partition_1_worker, %{topic: ^partition_1, segment: 1}}

    :ok = Consumer.ack(partition_0_worker, msg_1.message_id)
    refute_receive {:consumer, _worker, _message}, @quiet_period
    refute_received {:consumer_started, _worker, %{topic: ^lower_segment}}

    :ok = Consumer.ack(partition_1_worker, msg_5.message_id)
    assert_receive {:consumer, lower_worker, %{payload: "msg-1 after migration"}}, @receive_timeout
    assert_receive {:consumer, ^lower_worker, %{payload: "msg-5 after migration"} = last}, @receive_timeout
    assert_received {:consumer_started, ^lower_worker, %{topic: ^lower_segment, segment: 2}}
    assert :ok = Consumer.ack(lower_worker, last.message_id)
  end

  @tag skip: "needs the broker to create a migrated topic's subscriptions on its new segments (#309)"
  test "reads the segments a migration adds from their start, even at :latest", %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-migrated-latest")
    scalable_topic = System.topic(namespace, "scalable-stream-migrated-latest", "topic")
    lower_segment = System.topic(namespace, "scalable-stream-migrated-latest/0000-7fff-2", "segment")
    upper_segment = System.topic(namespace, "scalable-stream-migrated-latest/8000-ffff-3", "segment")
    :ok = System.create_topic(topic, 2)
    :ok = System.create_subscription(topic, "test")
    publish(topic, [{"msg-1", "before migration"}])
    :ok = System.migrate_topic(topic)
    publish(scalable_topic, [{"msg-1", "lower after migration"}, {"msg-2", "upper after migration"}])

    start_consumer(scalable_topic, "test", [], initial_position: :latest)
    assert_receive {:consumer, _worker, %{payload: "before migration"}}, @receive_timeout
    assert_receive {:consumer, lower_worker, %{payload: "lower after migration"}}, @receive_timeout
    assert_receive {:consumer, upper_worker, %{payload: "upper after migration"}}, @receive_timeout
    assert_received {:consumer_started, ^lower_worker, %{topic: ^lower_segment}}
    assert_received {:consumer_started, ^upper_worker, %{topic: ^upper_segment}}
  end

  test "consumes a topic deleted and created again with the same segment", %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-recreated", "topic")
    :ok = System.create_scalable_topic(topic, 1)
    start_consumer(topic, "test", [], force_create_topic: false)
    assert_receive {:consumer_started, _worker, %{segment: 0}}, @receive_timeout

    :ok = System.delete_scalable_topic(topic)
    :ok = System.create_scalable_topic(topic, 1)
    publish(topic, [{"key", "after-recreation"}])

    assert_receive {:consumer, _worker, %{payload: "after-recreation"}}, @receive_timeout
  end

  test "consumes a topic deleted after a split and created again, whose layout epoch starts over",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-split-recreated", "topic")
    :ok = System.create_scalable_topic(topic, 1)
    :ok = System.split_scalable_segment(topic, 0)
    start_consumer(topic, "test", [], force_create_topic: false)
    assert_receive {:consumer_started, _worker, %{segment: 1}}, @receive_timeout
    assert_receive {:consumer_started, _worker, %{segment: 2}}, @receive_timeout

    :ok = System.delete_scalable_topic(topic)
    :ok = System.create_scalable_topic(topic, 1)
    publish(topic, [{"key", "after-recreation"}])

    assert_receive {:consumer, _worker, %{payload: "after-recreation"}}, @receive_timeout
  end

  test "replays a failed delivery before the next message for its key, without logging its payload",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-replay", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", fail_once: :atomics.new(1, []))
    assert_receive {:consumer_started, failing_worker, %{segment: 0}}, @receive_timeout
    ref = Process.monitor(failing_worker)

    log =
      capture_log([level: :error], fn ->
        publish(topic, [{"key", "private-payload"}, {"key", "second"}])
        assert_receive {:consumer, ^failing_worker, %{payload: "private-payload"} = failed}, @receive_timeout

        assert_receive {:DOWN, ^ref, :process, ^failing_worker, {:stream_delivery_failed, :intentional_failure}},
                       @receive_timeout

        assert_receive {:consumer_started, replacement_worker, %{segment: 0}}, @receive_timeout
        refute replacement_worker == failing_worker
        assert_receive {:consumer, ^replacement_worker, replayed}, @receive_timeout
        assert_receive {:consumer, ^replacement_worker, %{payload: "second"}}, @receive_timeout

        assert {replayed.payload, replayed.message_id} == {"private-payload", failed.message_id}
        refute_received {:consumer, ^failing_worker, %{payload: "second"}}
      end)

    assert log =~ "stream_delivery_failed"
    refute log =~ "private-payload"
  end

  test "logs a sustained exclusive conflict and keeps waiting for the previous owner", %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-conflict", "topic")
    :ok = System.create_scalable_topic(topic, 1)
    start_consumer(topic, "test", manual_ack: true)
    assert_receive {:consumer_started, holder, %{segment: 0, subscription_type: :exclusive}}, @receive_timeout

    holder_state = :sys.get_state(holder)
    contender_id = :erlang.unique_integer([:positive, :monotonic])
    contender = %{holder_state | broker_pid: nil, ready: false, consumer_id: contender_id}

    log =
      capture_log([level: :warning], fn ->
        assert {:noreply, ^contender} = StreamWorker.handle_info({:retry_subscribe, 1_500}, contender)
      end)

    assert log =~ "Consumer for #{holder_state.topic} cannot subscribe to test"
    assert log =~ "Exclusive consumer is already connected"
    assert_receive {:retry_subscribe, backoff} when backoff > 1_500, @receive_timeout
  end

  defp publish(topic, messages) do
    Utils.seed_topic(topic, messages, client: @client, producer_opts: [producer_type: :scalable])
  end

  defp start_consumer(topic, subscription, callback_opts, opts \\ []) do
    {:ok, consumer} =
      Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        Keyword.merge(
          [
            client: @client,
            consumer_type: :stream,
            initial_position: :earliest,
            init_args: [forward_to: self()] ++ callback_opts
          ],
          opts
        )
      )

    on_exit(fn -> Consumer.stop(consumer, client: @client) end)
    consumer
  end
end
