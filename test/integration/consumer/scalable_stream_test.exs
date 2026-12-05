defmodule Pulsar.Integration.Consumer.ScalableStreamTest do
  use Pulsar.Test.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer
  alias Pulsar.Consumer.Callback
  alias Pulsar.Consumer.StreamWorker

  @draining [:pulsar, :consumer, :segment, :draining]
  @receive_timeout 30_000

  defmodule ManualAck do
    @moduledoc false
    use Callback

    def init(test, context) do
      send(test, {:consumer_started, self(), context})
      {:ok, test}
    end

    def handle_message(message, test) do
      send(test, {:consumer, self(), message})
      {:noreply, test}
    end
  end

  defmodule FailOnce do
    @moduledoc false
    use Callback

    def init({test, _failed} = state, context) do
      send(test, {:consumer_started, self(), context})
      {:ok, state}
    end

    def handle_message(message, {test, failed} = state) do
      send(test, {:consumer, self(), message})

      if :atomics.compare_exchange(failed, 1, 0, 1) == :ok do
        {:error, :processing_failed, state}
      else
        {:ok, state}
      end
    end
  end

  @tag telemetry_listen: [@draining]
  test "shares a segment with a second consumer once the first acknowledges what it was delivered",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-rebalance", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", ManualAck, name: :first)
    assert_receive {:consumer_started, exclusive_worker, %{segment: 0, subscription_type: :exclusive}}, @receive_timeout
    publish(topic, [{"key", "before-rebalance"}])
    assert_receive {:consumer, ^exclusive_worker, %{payload: "before-rebalance"} = unacknowledged}, @receive_timeout
    ref = Process.monitor(exclusive_worker)

    start_consumer(topic, "test", ManualAck, name: :second)

    assert_receive {:telemetry_event,
                    %{event: @draining, measurements: %{pending: 1}, metadata: %{worker: ^exclusive_worker}}},
                   @receive_timeout

    refute_receive {:consumer_started, _worker, %{subscription_type: :key_shared}}, 500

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
    refute_receive {:consumer, _worker, %{payload: "before-rebalance"}}, 300
  end

  test "drains a sealed segment before delivering its successor's messages for the same key", %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-split", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", ManualAck)
    assert_receive {:consumer_started, predecessor_worker, %{segment: 0}}, @receive_timeout
    publish(topic, [{"key", "before-split"}])
    assert_receive {:consumer, ^predecessor_worker, %{payload: "before-split"} = before_split}, @receive_timeout

    :ok = System.split_scalable_segment(topic, 0)
    publish(topic, [{"key", "after-split"}])
    refute_receive {:consumer, _worker, %{payload: "after-split"}}, 500

    :ok = Consumer.ack(predecessor_worker, before_split.message_id)
    assert_receive {:consumer, successor_worker, %{payload: "after-split"} = after_split}, @receive_timeout
    refute successor_worker == predecessor_worker
    assert :ok = Consumer.ack(successor_worker, after_split.message_id)
  end

  test "replays a failed delivery before the next message for its key, without logging its payload",
       %{namespace: namespace} do
    topic = System.topic(namespace, "scalable-stream-replay", "topic")
    :ok = System.create_scalable_topic(topic, 1)

    start_consumer(topic, "test", FailOnce, init_args: {self(), :atomics.new(1, [])})
    assert_receive {:consumer_started, failing_worker, %{segment: 0}}, @receive_timeout
    ref = Process.monitor(failing_worker)

    log =
      capture_log([level: :error], fn ->
        publish(topic, [{"key", "private-payload"}, {"key", "second"}])
        assert_receive {:consumer, ^failing_worker, %{payload: "private-payload"} = failed}, @receive_timeout

        assert_receive {:DOWN, ^ref, :process, ^failing_worker, {:stream_delivery_failed, :processing_failed}},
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
    start_consumer(topic, "test", ManualAck)
    assert_receive {:consumer_started, holder, %{subscription_type: :exclusive}}, @receive_timeout

    holder_state = :sys.get_state(holder)
    contender_id = :erlang.unique_integer([:positive, :monotonic])
    contender = %{holder_state | broker_pid: nil, ready: false, consumer_id: contender_id}
    deadline_passed = :erlang.monotonic_time(:millisecond) - 1

    log =
      capture_log(fn ->
        assert {:noreply, ^contender} =
                 StreamWorker.handle_info({:retry_subscribe, 1_500, deadline_passed}, contender)
      end)

    assert log =~ "Waiting to attach #{holder_state.topic} to subscription test"
    assert log =~ "Exclusive consumer is already connected"
    assert_receive {:retry_subscribe, backoff, ^deadline_passed} when backoff > 1_500, @receive_timeout
  end

  defp publish(topic, messages), do: Utils.seed_topic(topic, messages, client: @client)

  defp start_consumer(topic, subscription, callback_module, opts \\ []) do
    {:ok, consumer} =
      Consumer.start(
        topic,
        subscription,
        callback_module,
        Keyword.merge([client: @client, consumer_type: :stream, initial_position: :earliest, init_args: self()], opts)
      )

    on_exit(fn -> Consumer.stop(consumer, client: @client) end)
    consumer
  end
end
