defmodule Pulsar.Integration.Producer.ScalableTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Test.Support.DummyConsumer

  @keys ["key-1", "key-2", "key-3", "key-4", "key-5"]
  @receive_timeout 20_000

  describe "a scalable topic" do
    # The Java client starts a JVM for each message it sends.
    @tag timeout: 120_000
    test "routes each key to the same segment as the Java client", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-routing", "topic")
      :ok = System.create_scalable_topic(topic, 2)
      producer = start_producer(topic, producer_type: :scalable)

      producer |> send_all(for(key <- @keys, do: {key, "elixir:" <> key})) |> await_all()
      :ok = System.produce_messages(topic, for(key <- @keys, do: {key, "java:" <> key}))

      start_consumer(topic, "test", consumer_type: :queue)
      worker_topics = receive_worker_topics(2)
      received = receive_topic_of_each_payload(worker_topics, 2 * length(@keys))

      for key <- @keys do
        assert received["elixir:" <> key] == received["java:" <> key]
      end

      assert received |> Map.values() |> Enum.uniq() |> length() == 2
    end

    test "keeps each key's messages in order across a split", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-split", "topic")
      :ok = System.create_scalable_topic(topic, 1)
      producer = start_producer(topic, producer_type: :scalable)
      sent_before_split = messages(1..20)
      sent_after_split = messages(21..60)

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

      producer =
        start_producer(topic, producer_type: :scalable, batch_enabled: true, batch_size: 1_000, flush_interval: 5_000)

      sent_before_split = messages(1..20)
      sent_after_split = messages(21..60)

      refs_before = send_all(producer, sent_before_split)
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
      sent_before_merge = messages(1..20)
      sent_after_merge = messages(21..60)

      refs_before = send_all(producer, sent_before_merge)
      :ok = System.merge_scalable_segments(topic, 0, 1)
      refs_after = send_all(producer, sent_after_merge)
      await_all(refs_before ++ refs_after)

      start_consumer(topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_merge ++ sent_after_merge))

      assert payloads_by_key(received) == payloads_by_key(sent_before_merge ++ sent_after_merge)
    end

    test "gives consumers sharing a segment only the keys of their own half, when batching", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-buckets", "topic")
      :ok = System.create_scalable_topic(topic, 1)

      start_consumer(topic, "shared", consumer_type: :stream, name: :first)
      assert_receive {:consumer_started, _worker, %{subscription_type: :exclusive}}, @receive_timeout
      start_consumer(topic, "shared", consumer_type: :stream, name: :second)
      assert_receive {:consumer_started, first, %{subscription_type: :key_shared}}, @receive_timeout
      assert_receive {:consumer_started, second, %{subscription_type: :key_shared}}, @receive_timeout

      producer = start_producer(topic, producer_type: :scalable, batch_enabled: true, flush_interval: 50)
      messages = messages(1..10)
      producer |> send_all(messages) |> await_all()

      deliveries =
        for _message <- messages do
          assert_receive {:consumer, worker, message}, @receive_timeout

          %{
            worker: worker,
            key: Pulsar.Message.key(message),
            entry: {message.message_id.ledgerId, message.message_id.entryId}
          }
        end

      {lower_half_keys, upper_half_keys} = Enum.split_with(@keys, &(Hash.entry_bucket_hash(&1) < 32_768))
      keys_received_by_first = deliveries |> Enum.filter(&(&1.worker == first)) |> Enum.map(& &1.key) |> Enum.uniq()
      keys_received_by_second = deliveries |> Enum.filter(&(&1.worker == second)) |> Enum.map(& &1.key) |> Enum.uniq()

      assert {Enum.sort(keys_received_by_first), Enum.sort(keys_received_by_second)} in [
               {lower_half_keys, upper_half_keys},
               {upper_half_keys, lower_half_keys}
             ]

      keys_per_batch = deliveries |> Enum.group_by(& &1.entry, & &1.key) |> Map.values() |> Enum.map(&Enum.uniq/1)
      assert Enum.any?(keys_per_batch, &(length(&1) > 1))
    end
  end

  describe "a regular topic" do
    test "routes each key to the same partition as a classic producer", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-regular-routing")
      :ok = System.create_topic(topic, 3)
      scalable = start_producer(topic, producer_type: :scalable)
      classic = start_producer(topic, producer_type: :classic, name: "classic")

      for key <- @keys do
        {:ok, _message_id} = Pulsar.Producer.send(scalable, "scalable:" <> key, partition_key: key)
        {:ok, _message_id} = Pulsar.Producer.send(classic, "classic:" <> key, partition_key: key)
      end

      start_consumer(topic, "test", consumer_type: :classic)
      worker_topics = receive_worker_topics(3)
      received = receive_topic_of_each_payload(worker_topics, 2 * length(@keys))

      for key <- @keys do
        assert received["scalable:" <> key] == received["classic:" <> key]
      end
    end

    test "keeps each key's messages in order across a migration", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-migrate")
      :ok = System.create_topic(topic, 2)
      producer = start_producer(topic, producer_type: :scalable)
      sent_before_migration = messages(1..20)
      sent_after_migration = messages(21..60)

      refs_before = send_all(producer, sent_before_migration)
      :ok = System.migrate_topic(topic)
      refs_after = send_all(producer, sent_after_migration)
      await_all(refs_before ++ refs_after)

      scalable_topic = System.topic(namespace, "scalable-producer-migrate", "topic")
      start_consumer(scalable_topic, "test", consumer_type: :stream)
      received = receive_messages(length(sent_before_migration ++ sent_after_migration))

      assert payloads_by_key(received) == payloads_by_key(sent_before_migration ++ sent_after_migration)
    end

    test "keeps each key's messages in order across a migration, with batches waiting to be flushed",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-producer-migrate-batched")
      :ok = System.create_topic(topic, 2)

      producer =
        start_producer(topic, producer_type: :scalable, batch_enabled: true, batch_size: 1_000, flush_interval: 5_000)

      sent_before_migration = messages(1..20)
      sent_after_migration = messages(21..60)

      refs_before = send_all(producer, sent_before_migration)
      :ok = System.migrate_topic(topic)
      refs_after = send_all(producer, sent_after_migration)
      await_all(refs_before ++ refs_after)

      scalable_topic = System.topic(namespace, "scalable-producer-migrate-batched", "topic")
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

      assert {:ok, message_id} = Pulsar.Producer.send(producer, "created", partition_key: "key-1")
      assert message_id.partition == -1
    end

    test "stops the producer when missing and the broker does not create topics", %{namespace: namespace} do
      namespace = namespace <> "-no-auto-creation"
      :ok = System.create_namespace(namespace)
      on_exit(fn -> System.delete_namespace(namespace) end)
      :ok = System.disable_auto_topic_creation(namespace)

      topic = System.topic(namespace, "scalable-producer-missing")
      {:ok, producer} = Pulsar.Producer.start(topic, client: @client, producer_type: :scalable)
      ref = Process.monitor(producer)

      assert_receive {:DOWN, ^ref, :process, ^producer, :shutdown}, @receive_timeout
    end
  end

  # Each key sent once per number, interleaved: {"key-1", "key-1:1"}, {"key-2", "key-2:1"}, ...
  defp messages(numbers) do
    for n <- numbers, key <- @keys, do: {key, "#{key}:#{n}"}
  end

  defp start_producer(topic, opts) do
    {:ok, producer} = Pulsar.Producer.start(topic, [client: @client] ++ opts)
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
    for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))
  end

  defp start_consumer(topic, subscription, opts) do
    {:ok, consumer} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        [client: @client, initial_position: :earliest, init_args: [forward_to: self()]] ++ opts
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
end
