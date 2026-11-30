defmodule Pulsar.Integration.Producer.BatchTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Test.Support.DummyConsumer

  @topic "persistent://public/default/producer-batch-test"
  @batch_published [:pulsar, :producer, :batch, :published]

  describe "batch producer" do
    @tag telemetry_listen: [@batch_published]
    test "fills one entry per :batch_size messages, and sends each as it fills" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("multi-batch", batch_size: 3, flush_interval: 30_000)

      [producer] = Topology.workers(producer_pid)
      producer_name = :sys.get_state(producer).producer_name

      messages = Enum.map(1..12, &"msg-#{&1}")
      send_messages(producer_pid, messages)

      assert_messages_received(consumer_pid, messages)

      # Twelve messages at three to a batch, and nothing left over.
      for _batch <- 1..4, do: assert_batch_published(producer_name, 3)
      refute_batch_published(producer_name)
    end

    # A batched message carries its key, properties and event time per entry rather than on the
    # message that carried them, so this is the shape Pulsar.Message's accessors have to resolve.
    @tag telemetry_listen: [@batch_published]
    test "each message in a batch keeps its own key, properties and event time" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("per-entry-metadata", batch_size: 3, flush_interval: 30_000)

      [producer] = Topology.workers(producer_pid)
      producer_name = :sys.get_state(producer).producer_name

      event_time = DateTime.utc_now()
      event_time_ms = DateTime.to_unix(event_time, :millisecond)

      sends =
        Enum.map(1..3, fn i ->
          Task.async(fn ->
            Pulsar.Producer.send(producer_pid, "entry-#{i}",
              partition_key: "key-#{i}",
              properties: %{"entry" => "#{i}"},
              event_time: event_time
            )
          end)
        end)

      assert Enum.all?(Task.await_many(sends, 10_000), &match?({:ok, _}, &1))

      expected_payloads = Enum.map(1..3, &"entry-#{&1}")
      received = assert_messages_received(consumer_pid, expected_payloads)

      # The assertions below only mean anything if these arrived as one batch.
      assert_batch_telemetry(count: 3, producer_name: producer_name)

      by_payload = Map.new(received, &{&1.payload, &1})

      for i <- 1..3 do
        message = Map.fetch!(by_payload, "entry-#{i}")

        assert Pulsar.Message.key(message) == "key-#{i}"
        assert Pulsar.Message.properties(message) == %{"entry" => "#{i}"}
        assert Pulsar.Message.event_time(message) == event_time_ms
      end
    end

    # The entry carries the first message's key, for Key_Shared to dispatch on. A message that set
    # none of its own reads as having none, as through the Java client.
    test "a message without a key or properties reads as having none, though the first has them" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("keyless-member", batch_size: 2, flush_interval: 30_000)

      {:ok, keyed} =
        Pulsar.Producer.send_async(producer_pid, "keyed",
          partition_key: "key-1",
          ordering_key: "ordered-1",
          properties: %{"a" => "1"}
        )

      {:ok, keyless} = Pulsar.Producer.send_async(producer_pid, "keyless")
      assert {:ok, _message_id} = Pulsar.Producer.await(keyed, 10_000)
      assert {:ok, _message_id} = Pulsar.Producer.await(keyless, 10_000)

      by_payload = consumer_pid |> assert_messages_received(["keyed", "keyless"]) |> Map.new(&{&1.payload, &1})
      %{"keyed" => keyed_message, "keyless" => keyless_message} = by_payload

      # One entry, carrying the first message's key.
      assert {keyed_message.message_id.ledgerId, keyed_message.message_id.entryId} ==
               {keyless_message.message_id.ledgerId, keyless_message.message_id.entryId}

      assert keyless_message.raw.metadata.partition_key == "key-1"
      assert keyless_message.raw.metadata.ordering_key == "ordered-1"

      assert Pulsar.Message.key(keyed_message) == "key-1"
      assert Pulsar.Message.ordering_key(keyed_message) == "ordered-1"
      assert Pulsar.Message.properties(keyed_message) == %{"a" => "1"}
      assert Pulsar.Message.key(keyless_message) == nil
      assert Pulsar.Message.ordering_key(keyless_message) == nil
      assert Pulsar.Message.properties(keyless_message) == %{}
    end

    @tag telemetry_listen: [@batch_published]
    test "key-based batching gives every key an entry of its own, not just the first" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("key-based",
          batch_size: 4,
          flush_interval: 30_000,
          batch_builder: :key_based
        )

      [producer] = Topology.workers(producer_pid)
      producer_name = :sys.get_state(producer).producer_name

      keys = ["tenant-1", "tenant-2", "tenant-1", "tenant-2"]

      sends =
        keys
        |> Enum.with_index()
        |> Enum.map(fn {key, i} ->
          Task.async(fn -> Pulsar.Producer.send(producer_pid, "keyed-#{i}", partition_key: key) end)
        end)

      assert Enum.all?(Task.await_many(sends, 10_000), &match?({:ok, _}, &1))

      expected_payloads = Enum.map(0..3, &"keyed-#{&1}")
      received = assert_messages_received(consumer_pid, expected_payloads)

      # One entry per key, rather than the single entry the default builder would have sent.
      assert_batch_published(producer_name, 2)
      assert_batch_published(producer_name, 2)
      refute_batch_published(producer_name)

      # Every message dispatches on its own key, not on whichever one led the batch.
      for message <- received do
        assert message.raw.metadata.partition_key == Pulsar.Message.key(message)
      end
    end

    @tag telemetry_listen: [@batch_published]
    test "the entry a batch arrives as carries a key for Key_Shared to dispatch on" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("entry-key", batch_size: 2, flush_interval: 30_000)

      [producer] = Topology.workers(producer_pid)
      producer_name = :sys.get_state(producer).producer_name

      sends =
        Enum.map(1..2, fn i ->
          Task.async(fn -> Pulsar.Producer.send(producer_pid, "keyed-#{i}", partition_key: "tenant-1") end)
        end)

      assert Enum.all?(Task.await_many(sends, 10_000), &match?({:ok, _}, &1))

      received = assert_messages_received(consumer_pid, ["keyed-1", "keyed-2"])
      assert_batch_telemetry(count: 2, producer_name: producer_name)

      for message <- received do
        assert message.raw.metadata.partition_key == "tenant-1"
      end
    end

    # A batch spends one sequence id per message it carries, so the next batch has to start
    # past the whole range. Starting at the previous batch's first id repeats the ids consumers
    # see and understates the high-water mark the broker reports back on reconnect.
    @tag telemetry_listen: [@batch_published]
    test "consecutive batches claim sequence id ranges that do not overlap" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("sequence-ids", batch_size: 3, flush_interval: 30_000)

      [producer] = Topology.workers(producer_pid)

      messages = Enum.map(1..9, &"seq-#{&1}")
      send_messages(producer_pid, messages)

      received = assert_messages_received(consumer_pid, messages)

      assert :sys.get_state(producer).sequence_id == 9

      sequence_ids =
        received
        |> Enum.map(& &1.raw.single_metadata.sequence_id)
        |> Enum.sort()

      assert sequence_ids == Enum.to_list(1..9)
    end

    @tag telemetry_listen: [@batch_published]
    test "sends a batch the timer came due on, however little it holds" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("single-msg", batch_size: 100, flush_interval: 100)

      [producer] = Topology.workers(producer_pid)
      producer_name = :sys.get_state(producer).producer_name

      assert {:ok, _} = Pulsar.Producer.send(producer_pid, "single-msg")

      assert_messages_received(consumer_pid, ["single-msg"])
      assert_batch_telemetry(count: 1, producer_name: producer_name)
    end

    @tag telemetry_listen: [@batch_published]
    test "sends nothing when the timer comes due on an empty batch" do
      {_consumer_pid, producer_pid} =
        setup_producer_consumer("empty-batch", batch_size: 10, flush_interval: 50)

      # Wait for a few timer cycles without sending anything
      Process.sleep(200)

      [producer] = Topology.workers(producer_pid)
      state = :sys.get_state(producer)
      assert state.ready
      assert state.batch == []

      refute_batch_published(state.producer_name)
    end

    # A batch is kept within the broker's limit, so only a message over it on its own makes one the
    # broker would reject: a batch of one.
    test "refuses a batch the broker would reject, and keeps the connection" do
      {_consumer_pid, producer_pid} =
        setup_producer_consumer("oversized-batch", batch_size: 2, flush_interval: 30_000)

      over_the_limit = String.duplicate("x", 6 * 1024 * 1024)

      assert [{:error, :message_too_large}] = send_concurrently(producer_pid, [over_the_limit])

      # Reaching the broker with this would have closed the connection.
      assert [{:ok, _}, {:ok, _}] = send_concurrently(producer_pid, ["a", "b"])
    end

    # Each fits the broker's 5 MB limit on its own, and the two together do not. A short interval
    # flushes whatever is left buffered, well within the deadline.
    for {label, suffix, opts} <- [
          {"by default", "default", []},
          {"with no bound of its own", "unbound", [batch_max_bytes: false]}
        ] do
      @tag opts: opts, suffix: suffix
      test "publishes messages too large to share an entry in entries of their own, #{label}", %{
        opts: opts,
        suffix: suffix
      } do
        {consumer_pid, producer_pid} =
          setup_producer_consumer("large-#{suffix}", [batch_size: 10, flush_interval: 100] ++ opts)

        payloads = Enum.map(["a", "b"], &String.duplicate(&1, 3 * 1024 * 1024))
        refs = Enum.map(payloads, &elem(Pulsar.Producer.send_async(producer_pid, &1), 1))
        for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 10_000))

        received = assert_messages_received(consumer_pid, payloads)
        assert received |> Enum.map(&{&1.message_id.ledgerId, &1.message_id.entryId}) |> Enum.uniq() |> length() == 2
      end
    end

    # Together their payloads fit the broker's 5 MB limit, but not once each message and the entry
    # are framed, which the producer only knows once it has encoded the entry.
    test "splits an entry the broker would refuse once framed, and publishes both halves" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("split", batch_size: 2, batch_max_bytes: false, flush_interval: 30_000)

      [producer] = Topology.workers(producer_pid)
      limit = :sys.get_state(producer).broker_max_message_size
      size = div(limit - 20, 2)
      payloads = Enum.map(["a", "b"], &String.duplicate(&1, size))

      refs = Enum.map(payloads, &elem(Pulsar.Producer.send_async(producer_pid, &1), 1))
      for ref <- refs, do: assert({:ok, _message_id} = Pulsar.Producer.await(ref, 30_000))

      received = assert_messages_received(consumer_pid, payloads)
      assert received |> Enum.map(&{&1.message_id.ledgerId, &1.message_id.entryId}) |> Enum.uniq() |> length() == 2
    end

    # The broker reports an entry's error under its last sequence id, which for a batch is not the
    # one the producer keeps it under.
    @tag telemetry_listen: [@batch_published]
    test "answers every caller of a batch the broker refuses, with the broker's reason" do
      topic = @topic <> "-refused"
      :ok = System.create_topic(topic)
      :ok = System.set_max_message_size(topic, 1_024)

      # The policy reaches the broker's topic shortly after it is set. A message over the limit,
      # sent on its own by a producer that does not batch, tells when it has.
      {:ok, probe} = Pulsar.Producer.start(topic, client: @client, name: "refused-probe")
      :ok = Pulsar.Producer.await_ready(probe)
      oversized = String.duplicate("x", 2_000)

      Utils.wait_for(fn -> match?({:error, {:NotAllowedError, _}}, Pulsar.Producer.send(probe, oversized)) end,
        timeout: 15_000
      )

      {:ok, producer} =
        Pulsar.Producer.start(topic,
          client: @client,
          name: "refused-producer",
          batch_enabled: true,
          batch_size: 2,
          flush_interval: 30_000
        )

      :ok = Pulsar.Producer.await_ready(producer)
      [worker] = Topology.workers(producer)
      producer_name = :sys.get_state(worker).producer_name

      # Each fits the topic's limit, and the entry the two make does not.
      refs = Enum.map(["a", "b"], &elem(Pulsar.Producer.send_async(producer, String.duplicate(&1, 600)), 1))

      for ref <- refs do
        assert {:error, {:NotAllowedError, _message}} = Pulsar.Producer.await(ref, 10_000)
      end

      # One entry carried both, the one the broker refused.
      assert_batch_telemetry(count: 2, producer_name: producer_name)
    end

    test "a delayed message keeps its delay, and flushes the batch it could not join" do
      {consumer_pid, producer_pid} =
        setup_producer_consumer("delayed", batch_size: 10, flush_interval: 30_000)

      deliver_at = DateTime.shift(DateTime.utc_now(), second: 1)
      deliver_at_ms = DateTime.to_unix(deliver_at, :millisecond)

      [producer] = Topology.workers(producer_pid)

      # Neither fills the batch, so both wait for a flush that nothing has scheduled yet.
      pending =
        Enum.map(["batched-1", "batched-2"], fn payload ->
          {:ok, ref} = Pulsar.Producer.send_async(producer_pid, payload)
          ref
        end)

      # Sent from this process, so the state call is handled after both casts. Both are queued
      # before the delayed one arrives, making it the send that flushes them.
      assert :sys.get_state(producer).batched == 2

      assert {:ok, _message_id} = Pulsar.Producer.send(producer_pid, "delayed-1", deliver_at_time: deliver_at)

      assert Enum.all?(Enum.map(pending, &Pulsar.Producer.await(&1, 10_000)), &match?({:ok, _}, &1))

      messages = assert_messages_received(consumer_pid, ["batched-1", "batched-2", "delayed-1"])
      delayed = Enum.find(messages, &(&1.payload == "delayed-1"))
      batched = Enum.find(messages, &(&1.payload == "batched-1"))

      assert delayed.raw.metadata.deliver_at_time == deliver_at_ms

      # It arrived as an entry of its own: a batched message carries an index into its entry.
      assert delayed.message_id.batch_index == -1
      assert batched.message_id.batch_index >= 0
    end
  end

  # Helpers

  defp setup_producer_consumer(suffix, opts) do
    topic = @topic <> "-" <> suffix
    :ok = System.create_topic(topic)

    {:ok, consumer_group} =
      Pulsar.Consumer.start(topic, "batch-#{suffix}-sub", DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [consumer_pid] = Topology.workers(consumer_group)

    {:ok, producer_pid} =
      Pulsar.Producer.start(
        topic,
        [client: @client, name: "#{suffix}-producer", batch_enabled: true] ++ opts
      )

    :ok = Pulsar.Producer.await_ready(producer_pid)

    {consumer_pid, producer_pid}
  end

  defp send_messages(producer_pid, messages) do
    results = send_concurrently(producer_pid, messages)
    assert Enum.all?(results, &match?({:ok, _}, &1))
  end

  # A batch only flushes once :batch_size messages are in, so its callers have to be waiting
  # at the same time.
  defp send_concurrently(producer_pid, messages) do
    messages
    |> Enum.map(fn msg -> Task.async(fn -> Pulsar.Producer.send(producer_pid, msg) end) end)
    |> Task.await_many(10_000)
  end

  # Returns them in the order they were delivered, for a test that cares about that or about
  # what else they carried.
  defp assert_messages_received(consumer_pid, expected_payloads) do
    received =
      for _expected <- expected_payloads do
        assert_receive {:consumer, ^consumer_pid, message}
        message
      end

    assert Enum.sort(Enum.map(received, & &1.payload)) == Enum.sort(expected_payloads)

    received
  end

  defp assert_batch_telemetry(count: expected_count, producer_name: producer_name) do
    assert_batch_published(producer_name, expected_count)
    refute_batch_published(producer_name)
  end

  # Every test listening for this event is sent every producer's, so the name is what picks
  # this producer's out of the mailbox.
  defp assert_batch_published(producer_name, count) do
    assert_receive {:telemetry_event,
                    %{
                      event: @batch_published,
                      measurements: %{count: ^count},
                      metadata: %{producer_name: ^producer_name}
                    }}
  end

  defp refute_batch_published(producer_name) do
    refute_receive {:telemetry_event, %{event: @batch_published, metadata: %{producer_name: ^producer_name}}}
  end
end
