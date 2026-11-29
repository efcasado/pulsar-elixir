defmodule Pulsar.Integration.Consumer.ScalableStreamTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.StreamConsumer

  @topic "topic://public/default/scalable-stream-test"
  @drain_event [:pulsar, :consumer, :segment, :draining]

  def forward_drain(_event, measurements, metadata, pid), do: send(pid, {:draining, measurements, metadata})

  defmodule Deferred do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(pid, context) do
      send(pid, {:started, self(), context})
      {:ok, pid}
    end

    def handle_message(message, pid) do
      send(pid, {:delivered, self(), message})
      {:noreply, pid}
    end
  end

  test "a second consumer shares the segment after the old owner drains" do
    topic = @topic <> "-rebalance"
    :ok = System.create_scalable_topic(topic)
    first = start_stream(topic, :stream_first)

    assert_receive {:started, exclusive, %{segment: 0, subscription_type: :exclusive}}, 15_000
    on_exit(fn -> StreamConsumer.stop(first, client: @client) end)

    :ok = System.produce_messages(topic, [{"key", "before-rebalance"}])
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
    assert_receive {:DOWN, ^monitor, :process, ^exclusive, :normal}, 15_000

    assert_receive {:started, worker1, %{segment: 0, subscription_type: :key_shared}}, 15_000
    assert_receive {:started, worker2, %{segment: 0, subscription_type: :key_shared}}, 15_000
    refute worker1 == worker2

    :ok = System.produce_messages(topic, [{"key", "first"}, {"key", "second"}])
    assert_receive {:delivered, worker, %{payload: "first"}}, 15_000
    assert_receive {:delivered, ^worker, %{payload: "second", message_id: id}}, 15_000
    assert worker in [worker1, worker2]
    assert :ok = StreamConsumer.ack(worker, id)
    refute_receive {:delivered, _worker, %{payload: "before-rebalance"}}, 300
  end

  test "drains a sealed segment before delivering its successor's messages for the same key" do
    topic = @topic <> "-split"
    :ok = System.create_scalable_topic(topic)
    consumer = start_stream(topic, :stream_split)
    on_exit(fn -> StreamConsumer.stop(consumer, client: @client) end)

    assert_receive {:started, predecessor, %{segment: 0, subscription_type: :exclusive}}, 15_000
    :ok = System.produce_messages(topic, [{"key", "before-split"}])
    assert_receive {:delivered, ^predecessor, %{payload: "before-split", message_id: id}}, 15_000

    :ok = System.split_scalable_segment(topic, 0)
    :ok = System.produce_messages(topic, [{"key", "after-split"}])
    refute_receive {:delivered, _worker, %{payload: "after-split"}}, 500

    assert :ok = StreamConsumer.ack(predecessor, id)
    assert_receive {:delivered, successor, %{payload: "after-split", message_id: id}}, 20_000
    refute successor == predecessor
    assert :ok = StreamConsumer.ack(successor, id)
  end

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
