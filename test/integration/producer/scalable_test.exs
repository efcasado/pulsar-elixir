defmodule Pulsar.Integration.Producer.ScalableTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Test.Support.DummyConsumer

  @topic "topic://public/default/scalable-producer-test"

  # Each message the CLI sends starts a JVM, so a few keys: their hashes fall in both segments.
  @tag timeout: 120_000
  test "publishes each key to the segment that owns its hash, as the Java client does" do
    topic = @topic <> "-routing"
    :ok = System.create_scalable_topic(topic, 2)

    producer = start_producer(topic, "scalable-routing")
    keys = Enum.map(1..6, &"key-#{&1}")
    for key <- keys, do: assert({:ok, _message_id} = Pulsar.Producer.send(producer, "elixir:" <> key, partition_key: key))

    # The same keys through the CLI's Java client.
    :ok = System.produce_messages(topic, Enum.map(keys, &{&1, "java:" <> &1}))

    received = consume(topic, "scalable-routing", 2 * length(keys))

    for key <- keys do
      elixir = Map.fetch!(received, "elixir:" <> key)
      java = Map.fetch!(received, "java:" <> key)

      assert elixir == java
      assert covers?(elixir, Hash.segment_hash(key))
    end
  end

  test "keeps each key's messages in order across a split" do
    topic = @topic <> "-split"
    :ok = System.create_scalable_topic(topic, 1)
    producer = start_producer(topic, "scalable-split")

    sends = keyed_sends(1..60)
    {before, later} = Enum.split(sends, 100)

    refs = Enum.map(before, &send_async(producer, &1))
    :ok = System.split_scalable_segment(topic, 0)
    refs = refs ++ Enum.map(later, &send_async(producer, &1))

    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
    assert_in_order(topic, "scalable-split", sends)
  end

  test "keeps each key's messages in order across a merge" do
    topic = @topic <> "-merge"
    :ok = System.create_scalable_topic(topic, 2)
    producer = start_producer(topic, "scalable-merge")

    sends = keyed_sends(1..60)
    {before, later} = Enum.split(sends, 100)

    refs = Enum.map(before, &send_async(producer, &1))
    :ok = System.merge_scalable_segments(topic, 0, 1)
    refs = refs ++ Enum.map(later, &send_async(producer, &1))

    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
    assert_in_order(topic, "scalable-merge", sends)
  end

  # Five keys, each sent `numbers` in turn, interleaved.
  defp keyed_sends(numbers) do
    for number <- numbers, key <- Enum.map(1..5, &"key-#{&1}"), do: {key, "#{key}:#{number}"}
  end

  defp start_producer(topic, name) do
    {:ok, producer} = Pulsar.Producer.start(topic, client: @client, name: name)
    :ok = Pulsar.Producer.await_ready(producer)
    producer
  end

  defp send_async(producer, {key, payload}) do
    {:ok, ref} = Pulsar.Producer.send_async(producer, payload, partition_key: key)
    ref
  end

  # Every payload, with the topic of the segment it was read from.
  defp consume(topic, subscription, count) do
    {:ok, consumer} =
      Pulsar.QueueConsumer.start(topic, subscription, DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    on_exit(fn -> Pulsar.QueueConsumer.stop(consumer, client: @client) end)

    Enum.reduce(1..count, %{}, fn _message, received ->
      assert_receive {:consumer, worker, message}, 15_000
      Map.put(received, message.payload, segment_topic(worker))
    end)
  end

  defp segment_topic(worker), do: :sys.get_state(worker).topic

  # A segment topic names its hash range, as in segment://tenant/namespace/topic/0000-7fff-1.
  defp covers?(segment_topic, hash) do
    [first, last, _id] = segment_topic |> String.split("/") |> List.last() |> String.split("-")
    hash >= String.to_integer(first, 16) and hash <= String.to_integer(last, 16)
  end

  # A stream consumer delivers a key's messages in the order its segments hold them, reading a
  # sealed segment before the segments that replace it.
  defp assert_in_order(topic, subscription, sends) do
    {:ok, consumer} =
      Pulsar.StreamConsumer.start(topic, subscription, DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    on_exit(fn -> Pulsar.StreamConsumer.stop(consumer, client: @client) end)

    received =
      for _message <- sends do
        assert_receive {:consumer, _worker, message}, 20_000
        message.payload
      end

    by_key = fn payloads -> Enum.group_by(payloads, &(&1 |> String.split(":") |> hd())) end
    assert by_key.(received) == by_key.(Enum.map(sends, &elem(&1, 1)))
  end
end
