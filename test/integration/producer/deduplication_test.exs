defmodule Pulsar.Integration.Producer.DeduplicationTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData
  alias Pulsar.Test.Support.DummyConsumer

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "producer-dedup-test")}
  end

  # The broker's "not persisted" message id, which reaches us as an unsigned 64-bit -1.
  @deduplicated 18_446_744_073_709_551_615

  describe "a topic with deduplication enabled" do
    test "a producer restarting under the same name resumes past the sequence id it reached", %{topic: topic} do
      {consumer_pid, topic} = setup_topic(topic, "resume")

      producer = start_producer(topic, "resume-producer")
      first = Enum.map(1..5, &"first-#{&1}")
      Enum.each(first, fn payload -> assert {:ok, _} = Pulsar.Producer.send(producer, payload) end)

      assert worker_state(producer).sequence_id == 5
      assert :ok = Pulsar.Producer.stop(producer, client: @client)

      producer = start_producer(topic, "resume-producer")
      assert worker_state(producer).sequence_id == 5

      second = Enum.map(1..5, &"second-#{&1}")

      for payload <- second do
        assert {:ok, %MessageIdData{} = message_id} = Pulsar.Producer.send(producer, payload)
        refute message_id.ledgerId == @deduplicated
      end

      assert_messages_received(consumer_pid, first ++ second)
    end

    @tag telemetry_listen: [[:pulsar, :producer, :opened, :stop]]
    test "a queued producer resumes past what the holder of the same name published meanwhile", %{
      topic: topic,
      broker: broker
    } do
      {consumer_pid, topic} = setup_topic(topic, "failover")
      standby_client = Utils.start_isolated_client(:deduplication_standby, broker)
      opts = [name: "failover-producer", access_mode: :wait_for_exclusive]

      {:ok, holder} = Pulsar.Producer.start(topic, [client: @client] ++ opts)
      :ok = Pulsar.Producer.await_ready(holder)
      assert_receive {:telemetry_event, %{metadata: %{topic: ^topic, success: true}}}

      {:ok, standby} = Pulsar.Producer.start(topic, [client: standby_client] ++ opts)
      assert_receive {:telemetry_event, %{metadata: %{topic: ^topic, success: true}}}, 10_000

      first = Enum.map(1..5, &"holder-#{&1}")
      for payload <- first, do: assert({:ok, %MessageIdData{}} = Pulsar.Producer.send(holder, payload))
      :ok = Pulsar.Producer.stop(holder, client: @client)

      :ok = Pulsar.Producer.await_ready(standby, timeout: 10_000)
      assert worker_state(standby).sequence_id == 5

      second = Enum.map(1..5, &"standby-#{&1}")
      for payload <- second, do: assert({:ok, %MessageIdData{}} = Pulsar.Producer.send(standby, payload))

      assert_messages_received(consumer_pid, first ++ second)
    end

    @tag telemetry_listen: [[:pulsar, :producer, :opened, :stop], [:pulsar, :producer, :disconnected]]
    test "a producer that gets its topic back stores what it took while another of its name had it", %{
      topic: topic,
      broker: broker
    } do
      {consumer_pid, topic} = setup_topic(topic, "failback")
      opts = [name: "failback-producer", access_mode: :wait_for_exclusive]

      holder_client = Utils.start_isolated_client(:failback_holder, broker)
      {:ok, holder} = Pulsar.Producer.start(topic, [client: holder_client] ++ opts)
      :ok = Pulsar.Producer.await_ready(holder)
      assert_receive {:telemetry_event, %{event: [_, _, :opened, _], metadata: %{topic: ^topic, success: true}}}

      standby_client = Utils.start_isolated_client(:failback_standby, broker)
      {:ok, standby} = Pulsar.Producer.start(topic, [client: standby_client] ++ opts)
      assert_receive {:telemetry_event, %{event: [_, _, :opened, _], metadata: %{topic: ^topic, success: true}}}, 10_000

      assert {:ok, %MessageIdData{}} = Pulsar.Producer.send(holder, "holder")
      Process.exit(worker_state(holder).broker_pid, :kill)
      assert_receive {:telemetry_event, %{event: [_, _, :disconnected], metadata: %{topic: ^topic}}}
      {:ok, held} = Pulsar.Producer.send_async(holder, "held")

      :ok = Pulsar.Producer.await_ready(standby, timeout: 10_000)
      assert {:ok, %MessageIdData{}} = Pulsar.Producer.send(standby, "standby")

      # The broker fences the holder off if it asks for the topic only after the standby has left.
      assert_receive {:telemetry_event, %{event: [_, _, :opened, _], metadata: %{topic: ^topic, success: true}}}, 10_000
      :ok = Pulsar.Producer.stop(standby, client: standby_client)

      assert {:ok, %MessageIdData{}} = Pulsar.Producer.await(held, 30_000)
      assert_messages_received(consumer_pid, ["holder", "standby", "held"])
    end

    # Resuming the counter stops a producer colliding with itself, but two sharing a name, or a
    # topic whose mark rolled back, still reissue an id the broker has seen. Rewinding the
    # counter is how that is reached from a single producer.
    test "a send the broker discards as a duplicate answers with no message id", %{topic: topic} do
      {consumer_pid, topic} = setup_topic(topic, "reissued")

      producer = start_producer(topic, "reissued-producer")
      assert {:ok, _} = Pulsar.Producer.send(producer, "stored")

      [worker] = Topology.workers(producer)
      :sys.replace_state(worker, &%{&1 | sequence_id: 0})

      # Discarded on its sequence id, despite this payload never having been published.
      assert {:ok, :deduplicated} = Pulsar.Producer.send(producer, "discarded")

      # Published after the discarded one and on the same topic, so its arrival is the point at
      # which "discarded" would have arrived too had the broker stored it.
      assert {:ok, _} = Pulsar.Producer.send(producer, "barrier")
      received = assert_messages_received(consumer_pid, ["stored", "barrier"])

      assert ["stored", "barrier"] == Enum.map(received, & &1.payload)
    end

    test "a chunked message is not deduplicated, though an unchunked one at the same id is", %{topic: topic} do
      {_consumer_pid, topic} = setup_topic(topic, "chunked")

      producer = start_producer(topic, "chunked-producer", chunking_enabled: true, max_message_size: 32)

      # Three unchunked sends take ids 1..3, so that is the mark the broker holds.
      for payload <- ["one", "two", "three"], do: assert({:ok, _} = Pulsar.Producer.send(producer, payload))

      [worker] = Topology.workers(producer)
      :sys.replace_state(worker, &%{&1 | sequence_id: 1})

      # Four chunks over ids 2..5, the first two of them at or below the mark.
      assert {:ok, %{num_chunks: 4}} = Pulsar.Producer.send(producer, String.duplicate("x", 128))
      assert worker_state(producer).pending_frames == %{}

      # The same id, unchunked, is discarded -- so it is is_chunk that exempts them.
      :sys.replace_state(worker, &%{&1 | sequence_id: 1})
      assert {:ok, :deduplicated} = Pulsar.Producer.send(producer, "unchunked")
    end

    @tag telemetry_listen: [[:pulsar, :producer, :message, :deduplicated]]
    test "a discarded batch answers every caller and reports the messages it carried", %{topic: topic} do
      {_consumer_pid, topic} = setup_topic(topic, "batch")

      producer = start_producer(topic, "batch-producer", batch_enabled: true, batch_size: 3, flush_interval: 30_000)
      producer_name = worker_state(producer).producer_name

      assert [ok: _, ok: _, ok: _] = send_concurrently(producer, ["a", "b", "c"])

      [worker] = Topology.workers(producer)
      :sys.replace_state(worker, &%{&1 | sequence_id: 0})

      assert [ok: :deduplicated, ok: :deduplicated, ok: :deduplicated] =
               send_concurrently(producer, ["d", "e", "f"])

      assert_receive {:telemetry_event,
                      %{
                        event: [:pulsar, :producer, :message, :deduplicated],
                        measurements: %{count: 3},
                        metadata: %{producer_name: ^producer_name}
                      }},
                     5_000
    end
  end

  # Helpers

  defp setup_topic(base_topic, suffix) do
    topic = base_topic <> "-" <> suffix
    :ok = System.create_topic(topic)
    :ok = System.enable_deduplication(topic)

    {:ok, consumer_group} =
      Pulsar.Consumer.start(topic, "dedup-#{suffix}-sub", DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [consumer_pid] = Topology.workers(consumer_group)

    {consumer_pid, topic}
  end

  defp start_producer(topic, name, opts \\ []) do
    {:ok, producer} = Pulsar.Producer.start(topic, [client: @client, name: name] ++ opts)

    :ok = Pulsar.Producer.await_ready(producer)

    producer
  end

  defp worker_state(producer) do
    [worker] = Topology.workers(producer)
    :sys.get_state(worker)
  end

  defp send_concurrently(producer, payloads) do
    payloads
    |> Enum.map(fn payload -> Task.async(fn -> Pulsar.Producer.send(producer, payload) end) end)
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
end
