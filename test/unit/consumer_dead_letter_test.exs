defmodule Pulsar.Consumer.DeadLetterTest do
  use ExUnit.Case, async: true

  alias Pulsar.Client
  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Consumer.Worker, as: ConsumerWorker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Proto
  alias Pulsar.Test.Support.Utils
  alias Pulsar.Topology
  alias Pulsar.Topology.Root

  @client __MODULE__
  @topic "persistent://public/default/orders"
  @subscription "billing"
  @consumer_name "#{@topic}-#{@subscription}"
  @default_dlq "#{@topic}-#{@subscription}-DLQ"

  defp opts(overrides) do
    Keyword.merge(
      [
        topic: @topic,
        name: @consumer_name,
        client: @client,
        subscription_name: @subscription,
        partition_discovery_interval_ms: false,
        dead_letter_policy: [max_redelivery: 3]
      ],
      overrides
    )
  end

  defp attach(overrides \\ []), do: DeadLetter.attach(opts(overrides), self())

  describe "attach/2" do
    test "a consumer without a dead letter policy attaches nothing" do
      assert {annotated, []} = attach(dead_letter_policy: nil)
      refute Keyword.has_key?(annotated, :dead_letter_table)
    end

    test "tells the workers where to find the producer it attached" do
      assert {annotated, [%{start: {DeadLetter, :start_producer, [_producer_opts, table]}}]} = attach()
      assert Keyword.fetch!(annotated, :dead_letter_table) == table
      assert DeadLetter.producer(table) == {:error, :no_dead_letter_producer}
    end

    test "defaults the topic to the base topic and subscription" do
      assert {_opts, [%{id: {:dead_letter, @default_dlq}} = spec]} = attach()
      assert {DeadLetter, :start_producer, [producer_opts, _table]} = spec.start
      assert Keyword.fetch!(producer_opts, :topic) == @default_dlq
    end

    test "honours an explicit dead letter topic" do
      explicit = "persistent://public/default/parked"

      assert {_opts, [%{id: {:dead_letter, ^explicit}}]} =
               attach(dead_letter_policy: [max_redelivery: 3, topic: explicit])
    end

    test "passes producer options through to the producer it attaches" do
      policy = [max_redelivery: 3, producer: [compression: :lz4, batch_enabled: false]]

      assert {_opts, [%{start: {_module, _fun, [producer_opts, _table]}}]} = attach(dead_letter_policy: policy)
      assert Keyword.fetch!(producer_opts, :compression) == :lz4
      assert Keyword.fetch!(producer_opts, :batch_enabled) == false
    end

    test "the consumer still decides the topic, client and name" do
      policy = [max_redelivery: 3, producer: [compression: :lz4]]

      assert {_opts, [%{start: {_module, _fun, [producer_opts, _table]}}]} = attach(dead_letter_policy: policy)
      assert Keyword.fetch!(producer_opts, :topic) == @default_dlq
      assert Keyword.fetch!(producer_opts, :client) == @client
      assert Keyword.fetch!(producer_opts, :name) == "#{@consumer_name}-dead-letter-producer-string"
    end

    test "publishes to a scalable dead letter topic through the scalable path" do
      scalable_dlq = "topic://public/default/parked"

      assert {_opts, [%{start: {_module, _fun, [producer_opts, _table]}}]} =
               attach(dead_letter_policy: [max_redelivery: 3, topic: scalable_dlq])

      assert Keyword.fetch!(producer_opts, :producer_type) == :scalable
    end

    test "publishes to a regular dead letter topic as its producer options say" do
      assert {_opts, [%{start: {_module, _fun, [classic_opts, _table]}}]} = attach()
      refute Keyword.has_key?(classic_opts, :producer_type)

      policy = [max_redelivery: 3, producer: [producer_type: :scalable]]
      assert {_opts, [%{start: {_module, _fun, [scalable_opts, _table]}}]} = attach(dead_letter_policy: policy)
      assert Keyword.fetch!(scalable_opts, :producer_type) == :scalable
    end

    test "distinct consumer registry names get distinct dead letter producer names" do
      {_opts, [%{start: {_, _, [atom_opts, _table]}}]} = attach(name: :orders)
      {_opts, [%{start: {_, _, [string_opts, _table]}}]} = attach(name: "orders")

      refute atom_opts[:name] == string_opts[:name]
    end
  end

  describe "origin_properties/3" do
    defp message(message_id, properties \\ []) do
      %Pulsar.Message{
        payload: "payload",
        message_id: message_id,
        raw: %{metadata: %{properties: Enum.map(properties, fn {k, v} -> %Proto.KeyValue{key: k, value: v} end)}}
      }
    end

    defp message_id(overrides \\ []) do
      struct(%Proto.MessageIdData{ledgerId: 7, entryId: 42, partition: -1, batch_index: -1}, overrides)
    end

    test "names the topic the message was consumed from" do
      properties = DeadLetter.origin_properties("orders-partition-2", "billing", message(message_id()))

      assert properties["REAL_TOPIC"] == "orders-partition-2"
    end

    test "names the subscription the message was consumed on" do
      properties = DeadLetter.origin_properties("orders", "billing", message(message_id()))

      assert properties["REAL_SUBSCRIPTION"] == "billing"
    end

    test "names the message it came from" do
      properties = DeadLetter.origin_properties("orders", "billing", message(message_id(partition: 3)))

      assert properties["ORIGIN_MESSAGE_ID"] == "7:42:3"
    end

    test "adds to the origin's properties rather than replacing them" do
      properties = DeadLetter.origin_properties("orders", "billing", message(message_id(), [{"tenant", "acme"}]))

      assert properties["tenant"] == "acme"
      assert Map.has_key?(properties, "REAL_TOPIC")
    end
  end

  describe "under a consumer topology" do
    setup do
      start_supervised!({Client, name: @client, host: "pulsar://127.0.0.1:1"})
      :ok
    end

    test "runs the dead letter producer as a child of the consumer it belongs to" do
      dlq = dead_letter_producer(root())

      assert is_pid(dlq)
      assert Topology.kind(dlq) == :root
      assert Topology.resource?(dlq, :producers)
    end

    test "restarts the dead letter producer when it dies" do
      root = root()
      table = table()
      dlq = dead_letter_producer(root)
      ref = Process.monitor(dlq)

      Process.exit(dlq, :kill)
      assert_receive {:DOWN, ^ref, :process, ^dlq, :killed}

      restarted = Utils.wait_for(fn -> dead_letter_producer(root) end, until: &(is_pid(&1) and &1 != dlq))

      assert is_pid(restarted)
      assert Topology.resource?(restarted, :producers)
      assert DeadLetter.producer(table) == {:ok, restarted}
    end

    test "a dead letter producer that was stopped is not started over" do
      root = root()
      dlq = dead_letter_producer(root)
      ref = Process.monitor(dlq)

      # A static child, so it is reached by id; stopping a :permanent child would start it over.
      :ok = Topology.stop(dlq)
      assert_receive {:DOWN, ^ref, :process, ^dlq, _reason}

      assert dead_letter_producer(root) == nil
    end

    test "goes down with the consumer that owns it" do
      root = root()
      dlq = dead_letter_producer(root)
      ref = Process.monitor(dlq)

      Supervisor.stop(root)

      assert_receive {:DOWN, ^ref, :process, ^dlq, _reason}
    end

    # It comes up even though the consumer's own discovery never resolves here, so it is not
    # sequenced behind it and does not wait on a broker.
    test "the dead letter producer is reached through its consumer, not the producer registry" do
      assert root() |> dead_letter_producer() |> is_pid()

      # Registering would tie a consumer's startup to a branch that restarts separately from it.
      assert Registry.count(Client.registry(:producers, @client)) == 0
    end

    test "records the producer for the consumer's workers" do
      root = root()
      table = table()

      assert DeadLetter.producer(table) == {:ok, dead_letter_producer(root)}
    end

    test "workers find the producer without asking the consumer's root" do
      root = root()
      table = table()
      :ok = :sys.suspend(root)

      assert {:ok, producer} = DeadLetter.producer(table)

      :ok = :sys.resume(root)
      assert producer == dead_letter_producer(root)
    end

    test "workers find a restarted producer in place of the one before it" do
      root = root()
      table = table()
      id = {:dead_letter, @default_dlq}

      :ok = Supervisor.terminate_child(root, id)
      assert DeadLetter.producer(table) == {:error, :no_dead_letter_producer}

      {:ok, restarted} = Supervisor.restart_child(root, id)
      assert DeadLetter.producer(table) == {:ok, restarted}
    end

    test "workers find no producer once their consumer is gone" do
      root = root()
      table = table()

      Supervisor.stop(root)

      assert DeadLetter.producer(table) == {:error, :no_dead_letter_producer}
    end

    test "a consumer without a dead letter policy has no such child" do
      assert [dead_letter_policy: nil] |> root() |> dead_letter_producer() == nil
    end

    defp dead_letter_producer(root) do
      case root |> Supervisor.which_children() |> List.keyfind({:dead_letter, @default_dlq}, 0) do
        {_id, pid, :supervisor, _modules} when is_pid(pid) -> pid
        _absent -> nil
      end
    end

    defp table do
      assert_received {:dead_letter_table, table}
      table
    end

    # The controller never resolves, so no consumer worker is started and none of this needs a broker.
    defp root(overrides \\ []) do
      registry = Client.registry(:consumers, @client)
      test = self()

      # Hands the test the table the root creates, which a worker finds in its options.
      companions = fn opts, root ->
        {annotated, specs} = DeadLetter.attach(opts, root)
        send(test, {:dead_letter_table, Keyword.get(annotated, :dead_letter_table)})
        {annotated, specs}
      end

      opts = Keyword.put(opts(overrides), :companions, companions)
      registration = [name: {:via, Registry, {registry, Keyword.fetch!(opts, :name)}}]

      start_supervised!(%{
        id: {:root, System.unique_integer([:positive])},
        type: :supervisor,
        restart: :temporary,
        start:
          {Root, :start_link,
           [
             ConsumerWorker,
             registration,
             :consumers,
             opts,
             [resolver: fn _topic, _opts -> Process.sleep(:infinity) end]
           ]}
      })
    end
  end
end
