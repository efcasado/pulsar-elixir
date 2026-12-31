defmodule Pulsar.Integration.Producer.ScalableTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Test.Support.DummyConsumer

  @keys ["customer-1", "customer-2", "customer-3", "customer-4", "customer-5", "customer-6"]
  # The broker divides each segment's entry hashes into four equal buckets.
  @entry_bucket_splits [16_384, 32_768, 49_152]
  @receive_timeout 30_000

  describe "a scalable topic" do
    # pulsar-client produce takes one key per call, and each call starts a JVM.
    @tag timeout: 120_000
    test "routes each key to the segment whose hash range holds it, as the Java client does", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-routing", "topic")
      # A segment is named after its hash range and its id.
      lower_segment = System.topic(namespace, "scalable-producer-routing/0000-7fff-0", "segment")
      upper_segment = System.topic(namespace, "scalable-producer-routing/8000-ffff-1", "segment")
      :ok = System.create_scalable_topic(topic, 2)
      producer = start_producer(topic, producer_type: :scalable)

      producer |> send_all(for(key <- @keys, do: {key, "elixir:" <> key})) |> await_all()
      :ok = System.produce_messages(topic, for(key <- @keys, do: {key, "java:" <> key}))

      start_consumer(topic, "test", consumer_type: :queue)
      worker_topics = receive_worker_topics(2)
      received = receive_topic_of_each_payload(worker_topics, 2 * length(@keys))

      for key <- @keys do
        segment = if Hash.segment_hash(key) <= 0x7FFF, do: lower_segment, else: upper_segment
        assert Map.fetch!(received, "elixir:" <> key) == segment
        assert Map.fetch!(received, "java:" <> key) == segment
      end
    end

    test "keeps each key's messages in order across a split", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-split", "topic")
      :ok = System.create_scalable_topic(topic, 1)
      producer = start_producer(topic, producer_type: :scalable)
      sent_before_split = messages_for_every_key(1..20)
      sent_after_split = messages_for_every_key(21..60)

      refs_before = send_all(producer, sent_before_split)
      :ok = System.split_scalable_segment(topic, 0)
      refs_after = send_all(producer, sent_after_split)
      await_all(refs_before ++ refs_after)

      start_consumer(topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_split ++ sent_after_split))

      assert payloads_by_key(received) == payloads_by_key(sent_before_split ++ sent_after_split)
    end

    test "keeps each key's messages in order across a split, with batches waiting to be flushed",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-split-batched", "topic")
      :ok = System.create_scalable_topic(topic, 1)

      # Longer than the split takes, so the batch is still waiting when its segment is sealed.
      producer =
        start_producer(topic, producer_type: :scalable, batch_enabled: true, batch_size: 1_000, flush_interval: 10_000)

      sent_before_split = messages_for_every_key(1..20)
      sent_after_split = messages_for_every_key(21..60)

      refs_before = send_all(producer, sent_before_split)
      assert messages_waiting_in_batches(producer) == [length(sent_before_split)]
      :ok = System.split_scalable_segment(topic, 0)
      refs_after = send_all(producer, sent_after_split)
      await_all(refs_before ++ refs_after)

      start_consumer(topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_split ++ sent_after_split))

      assert payloads_by_key(received) == payloads_by_key(sent_before_split ++ sent_after_split)
    end

    test "keeps each key's messages in order across a merge", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-merge", "topic")
      :ok = System.create_scalable_topic(topic, 2)
      producer = start_producer(topic, producer_type: :scalable)
      sent_before_merge = messages_for_every_key(1..20)
      sent_after_merge = messages_for_every_key(21..60)

      refs_before = send_all(producer, sent_before_merge)
      :ok = System.merge_scalable_segments(topic, 0, 1)
      refs_after = send_all(producer, sent_after_merge)
      await_all(refs_before ++ refs_after)

      start_consumer(topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_merge ++ sent_after_merge))

      assert payloads_by_key(received) == payloads_by_key(sent_before_merge ++ sent_after_merge)
    end

    test "batches by entry bucket, so that stream consumers sharing a segment each get the keys of their own buckets",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-buckets", "topic")
      :ok = System.create_scalable_topic(topic, 1)

      start_consumer(topic, "shared", consumer_type: :stream, name: :first)
      assert_receive {:consumer_started, _worker, %{subscription_type: :exclusive}}, @receive_timeout
      start_consumer(topic, "shared", consumer_type: :stream, name: :second)
      assert_receive {:consumer_started, shared_worker_1, %{subscription_type: :key_shared}}, @receive_timeout
      assert_receive {:consumer_started, shared_worker_2, %{subscription_type: :key_shared}}, @receive_timeout

      producer = start_producer(topic, producer_type: :scalable, batch_enabled: true, flush_interval: 50)
      sent = messages_for_every_key(1..10)
      producer |> send_all(sent) |> await_all()

      deliveries =
        for _message <- sent do
          assert_receive {:consumer, worker, message}, @receive_timeout
          key = Pulsar.Message.key(message)

          %{
            worker: worker,
            key: key,
            payload: message.payload,
            hash: Hash.entry_bucket_hash(key),
            entry: {message.message_id.ledgerId, message.message_id.entryId},
            batch_index: message.message_id.batch_index,
            entry_hash_min: message.raw.metadata.entry_hash_min,
            entry_hash_max: message.raw.metadata.entry_hash_max
          }
        end

      assert Enum.all?(deliveries, &(&1.batch_index >= 0))
      assert Enum.all?(deliveries, &(&1.entry_hash_min <= &1.hash and &1.hash <= &1.entry_hash_max))
      assert Enum.all?(deliveries, &(entry_bucket(&1.entry_hash_min) == entry_bucket(&1.entry_hash_max)))

      keys_per_batch = deliveries |> Enum.group_by(& &1.entry, & &1.key) |> Map.values() |> Enum.map(&Enum.uniq/1)
      assert Enum.any?(keys_per_batch, &(length(&1) > 1))

      workers_per_bucket =
        deliveries
        |> Enum.group_by(&entry_bucket(&1.hash), & &1.worker)
        |> Map.new(fn {bucket, workers} -> {bucket, Enum.uniq(workers)} end)

      assert %{0 => [lower_owner], 1 => [lower_owner], 2 => [upper_owner], 3 => [upper_owner]} = workers_per_bucket
      refute lower_owner == upper_owner
      assert Enum.sort([lower_owner, upper_owner]) == Enum.sort([shared_worker_1, shared_worker_2])

      received = for delivery <- deliveries, do: {delivery.key, delivery.payload}
      assert payloads_by_key(received) == payloads_by_key(sent)
    end
  end

  describe "a regular topic" do
    test "routes each key to the partition a classic producer does", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-regular-routing")
      :ok = System.create_topic(topic, 3)
      scalable = start_producer(topic, producer_type: :scalable)
      classic = start_producer(topic, producer_type: :classic, name: "classic")

      scalable |> send_all(for(key <- @keys, do: {key, "scalable:" <> key})) |> await_all()
      classic |> send_all(for(key <- @keys, do: {key, "classic:" <> key})) |> await_all()

      start_consumer(topic, "test", consumer_type: :classic)
      worker_topics = receive_worker_topics(3)
      received = receive_topic_of_each_payload(worker_topics, 2 * length(@keys))

      for key <- @keys do
        partition = Pulsar.Topic.partition(topic, Hash.partition(:murmur3_32, key, 3))
        assert Map.fetch!(received, "scalable:" <> key) == partition
        assert Map.fetch!(received, "classic:" <> key) == partition
      end
    end

    test "keeps each key's messages in order across a migration", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-migrate")
      scalable_topic = System.topic(namespace, "scalable-producer-migrate", "topic")
      :ok = System.create_topic(topic, 2)
      producer = start_producer(topic, producer_type: :scalable)
      sent_before_migration = messages_for_every_key(1..20)
      sent_after_migration = messages_for_every_key(21..60)

      refs_before = send_all(producer, sent_before_migration)
      :ok = System.migrate_topic(topic)
      refs_after = send_all(producer, sent_after_migration)
      await_all(refs_before ++ refs_after)

      start_consumer(scalable_topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_migration ++ sent_after_migration))

      assert payloads_by_key(received) == payloads_by_key(sent_before_migration ++ sent_after_migration)
    end

    test "keeps each key's messages in order across a migration, with batches waiting to be flushed",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-migrate-batched")
      scalable_topic = System.topic(namespace, "scalable-producer-migrate-batched", "topic")
      :ok = System.create_topic(topic, 2)

      # Longer than the migration takes, so the batches are still waiting when the partitions are sealed.
      producer =
        start_producer(topic, producer_type: :scalable, batch_enabled: true, batch_size: 1_000, flush_interval: 10_000)

      sent_before_migration = messages_for_every_key(1..20)
      sent_after_migration = messages_for_every_key(21..60)

      refs_before = send_all(producer, sent_before_migration)
      # Three of the six keys hash to each partition.
      assert messages_waiting_in_batches(producer) == [60, 60]
      :ok = System.migrate_topic(topic)
      refs_after = send_all(producer, sent_after_migration)
      await_all(refs_before ++ refs_after)

      start_consumer(scalable_topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_migration ++ sent_after_migration))

      assert payloads_by_key(received) == payloads_by_key(sent_before_migration ++ sent_after_migration)
    end

    test "is held up from migrating by a classic producer", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-held")
      :ok = System.create_topic(topic, 2)
      start_producer(topic, producer_type: :classic)

      error = assert_raise RuntimeError, fn -> System.migrate_topic(topic) end
      assert error.message =~ "legacy v4 client connection(s) still attached"
    end

    test "is created as a non-partitioned topic when missing", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-missing")
      producer = start_producer(topic, producer_type: :scalable)

      assert {:ok, _message_id} = Pulsar.Producer.send(producer, "created", partition_key: "customer-1")

      start_consumer(topic, "test", consumer_type: :classic)
      assert_receive {:consumer_started, worker, %{topic: ^topic}}, @receive_timeout
      assert_receive {:consumer, ^worker, %{payload: "created"}}, @receive_timeout
    end

    test "keeps the producer asking when missing and the broker does not create topics",
         %{namespace: namespace, broker: broker} do
      namespace = namespace <> "-no-auto-creation"
      :ok = System.create_namespace(namespace)
      on_exit(fn -> System.delete_namespace(namespace) end)
      :ok = System.disable_auto_topic_creation(namespace)
      client = Utils.start_isolated_client(:scalable_producer_not_created, broker)
      Utils.report_lookups(client: client)

      topic = System.topic(namespace, "scalable-producer-missing")
      {:ok, producer} = Pulsar.Producer.start(topic, client: client, producer_type: :scalable)

      worker = Utils.await_lookups(producer)
      assert Topology.workers(producer) == [worker]
      assert Pulsar.Producer.await_ready(producer, timeout: 100) == {:error, :timeout}
    end
  end

  defp messages_for_every_key(numbers) do
    for n <- numbers, key <- @keys, do: {key, "#{key}:#{n}"}
  end

  defp start_producer(topic, opts) do
    {:ok, producer} = Pulsar.Producer.start(topic, Keyword.merge([client: @client], opts))
    :ok = Pulsar.Producer.await_ready(producer)
    producer
  end

  defp send_all(producer, messages) do
    for {key, payload} <- messages do
      {:ok, ref} = Pulsar.Producer.send_async(producer, payload, partition_key: key)
      ref
    end
  end

  defp await_all(refs) do
    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, @receive_timeout))
  end

  defp messages_waiting_in_batches(producer) do
    :sys.get_state(Topology.router(producer))
    for worker <- Topology.workers(producer), do: :sys.get_state(worker).batch.count
  end

  defp start_consumer(topic, subscription, opts) do
    {:ok, consumer} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        Keyword.merge([client: @client, initial_position: :earliest, init_args: [forward_to: self()]], opts)
      )

    on_exit(fn -> Pulsar.Consumer.stop(consumer, client: @client) end)
    consumer
  end

  defp receive_worker_topics(count) do
    Map.new(1..count, fn _worker ->
      assert_receive {:consumer_started, worker, %{topic: topic}}, @receive_timeout
      {worker, topic}
    end)
  end

  defp receive_topic_of_each_payload(worker_topics, count) do
    Map.new(1..count, fn _message ->
      assert_receive {:consumer, worker, message}, @receive_timeout
      {message.payload, Map.fetch!(worker_topics, worker)}
    end)
  end

  defp receive_messages(count) do
    for _message <- 1..count do
      assert_receive {:consumer, _worker, message}, @receive_timeout
      {Pulsar.Message.key(message), message.payload}
    end
  end

  defp payloads_by_key(messages) do
    Enum.group_by(messages, fn {key, _payload} -> key end, fn {_key, payload} -> payload end)
  end

  defp entry_bucket(hash), do: Enum.count(@entry_bucket_splits, &(&1 <= hash))
end
