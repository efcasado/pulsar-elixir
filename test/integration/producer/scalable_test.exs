defmodule Pulsar.Integration.Producer.ScalableTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Topology

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "scalable-producer-test", "topic")}
  end

  # Each message the CLI sends starts a JVM, so a few keys: their hashes fall in both segments.
  @tag timeout: 120_000
  test "publishes each key to the segment that owns its hash, as the Java client does", %{topic: base_topic} do
    topic = base_topic <> "-routing"
    :ok = System.create_scalable_topic(topic, 2)

    producer = start_producer(topic, "scalable-routing", producer_type: :scalable)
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

  # Batching, the sends taken before the split fit in one batch and wait for a flush that should
  # not come before the split, so that the sealed segment's producer hands them back unpublished.
  @batching [batch_enabled: true, batch_size: 1_000, flush_interval: 5_000]

  for {batching, suffix, opts} <- [{"", "", []}, {", batching", "-batched", @batching}] do
    @tag opts: opts, suffix: suffix
    test "keeps each key's messages in order across a split#{batching}", %{topic: topic, opts: opts, suffix: suffix} do
      split_in_order(topic <> "-split" <> suffix, "scalable-split" <> suffix, opts)
    end
  end

  # Sends taken before the split are handed back by the sealed segment's producer, batched or not,
  # and published again behind it.
  defp split_in_order(topic, name, opts) do
    :ok = System.create_scalable_topic(topic, 1)
    producer = start_producer(topic, name, [producer_type: :scalable] ++ opts)

    sends = keyed_sends(1..60)
    {before, later} = Enum.split(sends, 100)

    refs = Enum.map(before, &send_async(producer, &1))

    if opts[:batch_enabled] do
      # Through the router, which forwards each send before it answers this call, to the worker.
      :sys.get_state(Topology.router(producer))
      [worker] = Topology.workers(producer)
      assert :sys.get_state(worker).batched == length(before)
    end

    :ok = System.split_scalable_segment(topic, 0)
    refs = refs ++ Enum.map(later, &send_async(producer, &1))

    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
    assert_in_order(topic, name, sends)
  end

  test "keeps each key's messages in order across a merge", %{topic: base_topic} do
    topic = base_topic <> "-merge"
    :ok = System.create_scalable_topic(topic, 2)
    producer = start_producer(topic, "scalable-merge", producer_type: :scalable)

    sends = keyed_sends(1..60)
    {before, later} = Enum.split(sends, 100)

    refs = Enum.map(before, &send_async(producer, &1))
    :ok = System.merge_scalable_segments(topic, 0, 1)
    refs = refs ++ Enum.map(later, &send_async(producer, &1))

    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
    assert_in_order(topic, "scalable-merge", sends)
  end

  describe "a regular topic" do
    test "publishes each key to the partition a classic producer would", %{topic: base_topic} do
      topic = regular(base_topic, "-regular-routing")
      :ok = System.create_topic(topic, 3)
      scalable = start_producer(topic, "regular-routing", producer_type: :scalable)
      classic = start_producer(topic, "classic-routing")

      keys = Enum.map(1..12, &"key-#{&1}")

      for key <- keys, {producer, type} <- [{scalable, "scalable:"}, {classic, "classic:"}] do
        assert {:ok, _message_id} = Pulsar.Producer.send(producer, type <> key, partition_key: key)
      end

      received = consume(topic, "regular-routing", 2 * length(keys))

      for key <- keys do
        assert received["scalable:" <> key] == received["classic:" <> key]
        assert received["scalable:" <> key] == Pulsar.Topic.partition(topic, Hash.partition(:murmur3_32, key, 3))
      end
    end

    # The migration is not forced: the producer's partitions say they are on the scalable path.
    for {batching, suffix, opts} <- [{"", "", []}, {", batching", "-batched", @batching}] do
      @tag opts: opts, suffix: suffix
      test "keeps each key's messages in order through a migration it does not hold up#{batching}", ctx do
        topic = regular(ctx.topic, "-regular-migrate" <> ctx.suffix)
        :ok = System.create_topic(topic, 2)
        producer = start_producer(topic, "regular-migrate" <> ctx.suffix, [producer_type: :scalable] ++ ctx.opts)

        sends = keyed_sends(1..60)
        {before, later} = Enum.split(sends, 100)

        refs = Enum.map(before, &send_async(producer, &1))
        :ok = System.migrate_topic(topic)
        refs = refs ++ Enum.map(later, &send_async(producer, &1))

        for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
        assert_in_order(String.replace_prefix(topic, "persistent://", "topic://"), "regular-migrate", sends)
      end
    end

    test "creates a missing regular topic, as a classic producer does", %{topic: base_topic} do
      topic = regular(base_topic, "-regular-missing")
      producer = start_producer(topic, "regular-missing", producer_type: :scalable)

      assert {:ok, _message_id} = Pulsar.Producer.send(producer, "created", partition_key: "key")
      assert [worker] = Topology.workers(producer)
      assert :sys.get_state(worker).topic == topic
    end

    # A namespace of its own, since the broker creates topics for every other test.
    test "gives up on a missing regular topic the broker does not create", %{namespace: namespace, broker: broker} do
      namespace = namespace <> "-manual"
      :ok = System.create_namespace(namespace)
      on_exit(fn -> System.delete_namespace(namespace) end)
      :ok = System.disable_auto_topic_creation(namespace)

      client = Utils.start_isolated_client(:scalable_producer_not_created, broker)
      topic = System.topic(namespace, "scalable-producer-test-not-created")
      {:ok, producer} = Pulsar.Producer.start(topic, client: client, name: "not-created", producer_type: :scalable)

      ref = Process.monitor(producer)
      assert_receive {:DOWN, ^ref, :process, ^producer, :shutdown}, 5_000
      refute producer in Pulsar.Client.producers(client)
    end

    test "a classic producer holds up the migration", %{topic: base_topic} do
      topic = regular(base_topic, "-regular-held")
      :ok = System.create_topic(topic, 2)
      start_producer(topic, "regular-held")

      error = assert_raise RuntimeError, fn -> System.migrate_topic(topic) end
      assert error.message =~ "legacy v4 client connection(s) still attached"
    end
  end

  defp regular(topic, suffix), do: String.replace_prefix(topic, "topic://", "persistent://") <> suffix

  # Two stream consumers share a segment by entry bucket. The broker gives each a contiguous half of
  # the segment's four buckets, and dispatches a whole entry by the bucket its producer stamped, so
  # a batch that mixed buckets would land every message on one consumer.
  test "batches by entry bucket, so a shared stream subscription gets each key from its owner", %{topic: base_topic} do
    topic = base_topic <> "-batched"
    :ok = System.create_scalable_topic(topic, 1)

    first = start_stream(topic, :batched_first)
    assert_receive {:consumer_started, _exclusive, %{subscription_type: :exclusive}}, 15_000
    second = start_stream(topic, :batched_second)
    on_exit(fn -> Enum.each([first, second], &Pulsar.Consumer.stop(&1, client: @client)) end)

    assert_receive {:consumer_started, _worker, %{subscription_type: :key_shared}}, 15_000
    assert_receive {:consumer_started, _worker, %{subscription_type: :key_shared}}, 15_000

    # Keys in each of the segment's four buckets: two in the first, two in the second, one in the
    # third and two in the last.
    keys = ["orders-1", "tenant-42", "a", "key", "key-7", "hello", "0123456789abcdef"]
    sends = for number <- 1..10, key <- keys, do: {key, "#{key}:#{number}"}

    {:ok, producer} =
      Pulsar.Producer.start(topic,
        client: @client,
        name: "scalable-batched",
        producer_type: :scalable,
        batch_enabled: true,
        flush_interval: 50
      )

    :ok = Pulsar.Producer.await_ready(producer)
    refs = Enum.map(sends, &send_async(producer, &1))
    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))

    splits = [16_384, 32_768, 49_152]
    bucket_of = fn hash -> Enum.count(splits, &(&1 <= hash)) end

    received =
      for _send <- sends do
        assert_receive {:consumer, worker, message}, 20_000
        key = Pulsar.Message.key(message)
        hash = Hash.entry_bucket_hash(key)

        # Batched, and stamped with a range within the message's own bucket.
        assert message.message_id.batch_index >= 0
        %{entry_hash_min: first, entry_hash_max: last} = message.raw.metadata
        assert first <= hash and hash <= last
        assert bucket_of.(first) == bucket_of.(last)

        entry = {message.message_id.ledgerId, message.message_id.entryId}
        {bucket_of.(hash), worker, message.payload, {entry, key}}
      end

    # Some entry carries more than one key: batching groups by bucket, not by key.
    assert received
           |> Enum.map(&elem(&1, 3))
           |> Enum.uniq()
           |> Enum.group_by(&elem(&1, 0))
           |> Enum.any?(fn {_entry, keys} -> length(keys) > 1 end)

    owners =
      received
      |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
      |> Map.new(fn {bucket, workers} -> {bucket, Enum.uniq(workers)} end)

    assert %{0 => [lower], 1 => [lower], 2 => [upper], 3 => [upper]} = owners
    refute lower == upper

    by_key = fn payloads -> Enum.group_by(payloads, &(&1 |> String.split(":") |> hd())) end
    assert by_key.(Enum.map(received, &elem(&1, 2))) == by_key.(Enum.map(sends, &elem(&1, 1)))
  end

  defp start_stream(topic, name) do
    {:ok, consumer} =
      Pulsar.Consumer.start(topic, "scalable-batched", DummyConsumer,
        consumer_type: :stream,
        client: @client,
        name: name,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    consumer
  end

  # Five keys, each sent `numbers` in turn, interleaved.
  defp keyed_sends(numbers) do
    for number <- numbers, key <- Enum.map(1..5, &"key-#{&1}"), do: {key, "#{key}:#{number}"}
  end

  defp start_producer(topic, name, opts \\ []) do
    {:ok, producer} = Pulsar.Producer.start(topic, [client: @client, name: name] ++ opts)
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
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        consumer_type: :queue,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    on_exit(fn -> Pulsar.Consumer.stop(consumer, client: @client) end)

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
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        consumer_type: :stream,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    on_exit(fn -> Pulsar.Consumer.stop(consumer, client: @client) end)

    received =
      for _message <- sends do
        assert_receive {:consumer, _worker, message}, 20_000
        message.payload
      end

    by_key = fn payloads -> Enum.group_by(payloads, &(&1 |> String.split(":") |> hd())) end
    assert by_key.(received) == by_key.(Enum.map(sends, &elem(&1, 1)))
  end
end
