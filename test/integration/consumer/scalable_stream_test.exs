defmodule Pulsar.Integration.Consumer.ScalableStreamTest do
  use Pulsar.Test.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer.Callback
  alias Pulsar.StreamConsumer
  alias Pulsar.StreamConsumer.Worker

  @drain_event [:pulsar, :consumer, :segment, :draining]

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "scalable-stream-test", "topic")}
  end

  def forward_drain(_event, measurements, metadata, pid), do: send(pid, {:draining, measurements, metadata})

  defmodule Deferred do
    @moduledoc false
    use Callback

    def init(pid, context) do
      send(pid, {:started, self(), context})
      {:ok, pid}
    end

    def handle_message(message, pid) do
      send(pid, {:delivered, self(), message})
      {:noreply, pid}
    end
  end

  defmodule FailOnce do
    @moduledoc false
    use Callback

    def init({pid, _failure} = state, context) do
      send(pid, {:started, self(), context})
      {:ok, state}
    end

    def handle_message(message, {pid, failure} = state) do
      send(pid, {:delivered, self(), message})

      if :atomics.compare_exchange(failure, 1, 0, 1) == :ok do
        {:error, :processing_failed, state}
      else
        {:ok, state}
      end
    end
  end

  test "a second consumer shares the segment after the old owner drains", %{topic: base_topic} do
    topic = base_topic <> "-rebalance"
    :ok = System.create_scalable_topic(topic)
    first = start_stream(topic, :stream_first)

    assert_receive {:started, exclusive, %{segment: 0, subscription_type: :exclusive}}, 15_000
    on_exit(fn -> StreamConsumer.stop(first, client: @client) end)

    publish(topic, [{"key", "before-rebalance"}])
    assert_receive {:delivered, ^exclusive, %{payload: "before-rebalance", message_id: id}}, 15_000

    handler = {__MODULE__, self()}
    :ok = :telemetry.attach(handler, @drain_event, &__MODULE__.forward_drain/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    monitor = Process.monitor(exclusive)
    second = start_stream(topic, :stream_second)
    on_exit(fn -> StreamConsumer.stop(second, client: @client) end)
    assert_receive {:draining, %{pending: 1}, %{worker: ^exclusive}}, 15_000

    # The old owner has an unacked delivery. Neither a replacement nor the other
    # owner's worker can attach to this segment while the Exclusive subscription is open.
    refute_receive {:started, _worker, %{subscription_type: :key_shared}}, 500

    assert :ok = StreamConsumer.ack(exclusive, id)
    # Released, the old owner waits for its controller to take it out of the tree.
    assert_receive {:DOWN, ^monitor, :process, ^exclusive, :shutdown}, 15_000

    assert_receive {:started, worker1, %{segment: 0, subscription_type: :key_shared}}, 15_000
    assert_receive {:started, worker2, %{segment: 0, subscription_type: :key_shared}}, 15_000
    refute worker1 == worker2

    publish(topic, [{"key", "first"}, {"key", "second"}])
    # The next two deliveries, in the order they arrived: one worker, the key's order.
    assert_receive {:delivered, worker, first}, 15_000
    assert_receive {:delivered, ^worker, %{message_id: id} = second}, 15_000
    assert {first.payload, second.payload} == {"first", "second"}
    assert worker in [worker1, worker2]
    assert :ok = StreamConsumer.ack(worker, id)
    refute_receive {:delivered, _worker, %{payload: "before-rebalance"}}, 300
  end

  test "drains a sealed segment before delivering its successor's messages for the same key", %{topic: base_topic} do
    topic = base_topic <> "-split"
    :ok = System.create_scalable_topic(topic)
    consumer = start_stream(topic, :stream_split)
    on_exit(fn -> StreamConsumer.stop(consumer, client: @client) end)

    assert_receive {:started, predecessor, %{segment: 0, subscription_type: :exclusive}}, 15_000
    publish(topic, [{"key", "before-split"}])
    assert_receive {:delivered, ^predecessor, %{payload: "before-split", message_id: id}}, 15_000

    :ok = System.split_scalable_segment(topic, 0)
    publish(topic, [{"key", "after-split"}])
    refute_receive {:delivered, _worker, %{payload: "after-split"}}, 500

    assert :ok = StreamConsumer.ack(predecessor, id)
    assert_receive {:delivered, successor, %{payload: "after-split", message_id: id}}, 20_000
    refute successor == predecessor
    assert :ok = StreamConsumer.ack(successor, id)
  end

  test "replays a failed delivery before delivering the next message for its key", %{topic: base_topic} do
    topic = base_topic <> "-replay"
    :ok = System.create_scalable_topic(topic)

    {:ok, consumer} =
      StreamConsumer.start(topic, "orders", FailOnce,
        client: @client,
        initial_position: :earliest,
        init_args: {self(), :atomics.new(1, [])}
      )

    on_exit(fn -> StreamConsumer.stop(consumer, client: @client) end)
    assert_receive {:started, original, %{segment: 0}}, 15_000
    monitor = Process.monitor(original)
    payload = "stream-delivery-with-private-payload"

    log =
      capture_log([level: :error], fn ->
        publish(topic, [{"key", payload}, {"key", "second"}])

        assert_receive {:delivered, ^original, %{payload: ^payload, message_id: id}}, 15_000

        assert_receive {:DOWN, ^monitor, :process, ^original, {:stream_delivery_failed, :processing_failed}}, 15_000

        assert_receive {:started, replacement, %{segment: 0}}, 15_000
        refute replacement == original
        refute_received {:delivered, ^original, %{payload: "second"}}
        assert_receive {:delivered, ^replacement, replayed}, 15_000
        assert %{payload: ^payload, message_id: ^id} = replayed
        assert_receive {:delivered, ^replacement, %{payload: "second"}}, 15_000
      end)

    assert log =~ "stream_delivery_failed"
    refute log =~ payload
  end

  test "logs a sustained exclusive conflict and keeps waiting for the previous owner", %{topic: base_topic} do
    topic = base_topic <> "-conflict"
    :ok = System.create_scalable_topic(topic)
    consumer = start_stream(topic, :stream_conflict)
    on_exit(fn -> StreamConsumer.stop(consumer, client: @client) end)

    assert_receive {:started, holder, %{segment: 0, subscription_type: :exclusive}}, 15_000
    holder_state = :sys.get_state(holder)

    contender = %{
      holder_state
      | broker_pid: nil,
        ready: false,
        consumer_id: :erlang.unique_integer([:positive, :monotonic])
    }

    deadline = :erlang.monotonic_time(:millisecond) - 1

    log =
      capture_log(fn ->
        assert {:noreply, ^contender} = Worker.handle_info({:retry_subscribe, 1_500, deadline}, contender)
      end)

    assert log =~ "Waiting to attach #{holder_state.topic} to subscription orders"
    assert log =~ "Exclusive consumer is already connected"
    assert_receive {:retry_subscribe, backoff, ^deadline} when backoff > 1_500, 5_000
  end

  defp publish(topic, messages), do: Utils.seed_topic(topic, messages, client: @client)

  defp start_stream(topic, name) do
    {:ok, consumer} =
      StreamConsumer.start(topic, "orders", Deferred,
        client: @client,
        name: name,
        initial_position: :earliest,
        init_args: self()
      )

    consumer
  end
end
