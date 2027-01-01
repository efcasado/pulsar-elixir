defmodule Pulsar.ProducerTest do
  use ExUnit.Case, async: true

  alias Pulsar.Client
  alias Pulsar.Hash
  alias Pulsar.Producer
  alias Pulsar.Producer.Message
  alias Pulsar.Producer.Worker
  alias Pulsar.Test.Support.Utils
  alias Pulsar.Topology
  alias Pulsar.Topology.Root
  alias Pulsar.Topology.Routes

  defmodule RoutingWorker do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

    @impl true
    def init(opts) do
      Process.flag(:trap_exit, true)
      partition = opts[:partition] || 0

      if gate = opts[:gate] do
        send(gate, {:starting, self()})
        receive do: (:start -> :ok)
      end

      if opts[:refuses] && :atomics.get(opts[:refuses], 1) == partition do
        {:stop, :refused}
      else
        {:ok, partition}
      end
    end

    @impl true
    def handle_cast({:send_message, _message, _opts, from}, partition) do
      GenServer.reply(from, {:ok, partition})
      {:noreply, partition}
    end
  end

  defmodule EchoWorker do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

    @impl true
    def init(_opts), do: {:ok, nil}

    @impl true
    def handle_cast({:send_message, _message, metadata, from}, state) do
      GenServer.reply(from, {:ok, metadata})
      {:noreply, state}
    end
  end

  describe "the options of a send" do
    test "are encoded by its caller, for a batch only when the producer batches and the send has no delay" do
      opts = [properties: %{"a" => 1}, partition_key: "tenant-1", event_time: 5]
      delayed = [deliver_at_time: 1_900_000_000_000] ++ opts
      encoded = fn opts, batching? -> {:ok, Message.encode("payload", Message.prepare(opts), batching?)} end

      batching = start_echo_topology(batch_enabled: true)
      assert Producer.send(batching, "payload", opts) == encoded.(opts, true)
      assert Producer.send(batching, "payload", delayed) == encoded.(delayed, false)

      unbatched = start_echo_topology(batch_enabled: false)
      assert Producer.send(unbatched, "payload", opts) == encoded.(opts, false)
    end
  end

  describe "await_ready/2" do
    test "reports a missing named producer after the wait" do
      assert Producer.await_ready(:missing, client: :producer_missing_client, timeout: 0) ==
               {:error, :not_found}
    end

    test "reports a stale producer pid" do
      producer = spawn(fn -> :ok end)
      ref = Process.monitor(producer)
      assert_receive {:DOWN, ^ref, :process, ^producer, _reason}

      assert Producer.await_ready(producer, timeout: 25) == {:error, :not_found}
    end
  end

  describe "send/3" do
    test "accepts atom and string names" do
      opts = [client: :producer_send_missing_client]

      assert Producer.send(:missing, "payload", opts) == {:error, :not_found}
      assert Producer.send("missing", "payload", opts) == {:error, :not_found}
      assert Producer.stop(:missing, opts) == {:error, :not_found}
    end

    test "rejects unsupported target types" do
      assert_raise FunctionClauseError, fn -> send_message(Producer, 42, "payload") end
    end

    test "rejects non-binary payloads for pids and names" do
      for producer <- [self(), :producer] do
        assert_raise FunctionClauseError, fn -> send_message(Producer, producer, %{value: 1}) end
      end
    end

    test "rejects a supervisor pid without calling it" do
      supervisor = supervisor_pid()

      assert Producer.send(supervisor, "payload") == {:error, :not_found}
      assert Process.alive?(supervisor)
    end

    test "rejects a worker pid" do
      root = start_routing_topology()
      start_partitions(root, 1)
      [worker] = Topology.workers(root)

      assert Producer.send(worker, "payload") == {:error, :not_found}
      assert Producer.send_async(worker, "payload") == {:error, :not_found}
      assert Producer.send(root, "payload") == {:ok, 0}
    end
  end

  describe "send/3 with a finite timeout" do
    test "waits for the topology to be discovered" do
      root = start_routing_topology()
      assert Producer.send(root, "payload") == {:error, :not_ready}

      task = Utils.start_waiting(fn -> Producer.send(root, "payload", timeout: 5_000) end)
      start_partitions(root, 1)

      assert Task.await(task) == {:ok, 0}
    end

    test "waits for a worker that is replaced" do
      root = start_routing_topology()
      start_partitions(root, 1)
      partition = partition_supervisor(root, 0)
      :ok = Supervisor.terminate_child(partition, RoutingWorker)
      assert Producer.send(root, "payload") == {:error, :not_ready}

      task = Utils.start_waiting(fn -> Producer.send(root, "payload", timeout: 5_000) end)
      {:ok, _worker} = Supervisor.restart_child(partition, RoutingWorker)

      assert Task.await(task) == {:ok, 0}
    end

    test "ends at once when the producer has stopped" do
      root = start_routing_topology()
      start_partitions(root, 1)
      Supervisor.stop(root)

      assert Producer.send(root, "payload", timeout: 5_000) == {:error, {:producer_died, :noproc}}
    end

    test "does not move to another producer that takes the name" do
      client = :"producer-wait-#{System.unique_integer([:positive])}"

      root = start_routing_topology(name: :orders, registry: Client.registry(:producers, client))
      task = Utils.start_waiting(fn -> Producer.send(:orders, "payload", client: client, timeout: 5_000) end)

      Supervisor.stop(root)
      assert_receive :routing_resolution_started
      {:ok, replacement} = Client.lookup(:producers, :orders, client)
      assert replacement != root
      start_partitions(replacement, 1)

      assert Task.await(task) == {:error, :not_found}
    end

    test "ends in a timeout when no worker is ever ready" do
      root = start_routing_topology()

      assert Producer.send(root, "payload", timeout: 50) == {:error, :timeout}
    end
  end

  describe "send_async/3" do
    test "is answered as not ready for a worker that has stopped" do
      root = start_routing_topology()
      start_partitions(root, 1)
      :ok = Supervisor.terminate_child(partition_supervisor(root, 0), RoutingWorker)

      assert {:ok, ref} = Producer.send_async(root, "payload")
      assert Producer.await(ref) == {:error, :not_ready}
    end

    test "is refused for a producer that has stopped" do
      root = start_routing_topology()
      Supervisor.stop(root)

      assert Producer.send_async(root, "payload") == {:error, {:producer_died, :noproc}}
    end
  end

  describe "a send by name" do
    setup do
      client = :"producer-name-#{System.unique_integer([:positive])}"
      registry = Client.registry(:producers, client)
      %{client: client, registry: registry, root: start_routing_topology(name: :orders, registry: registry)}
    end

    test "finds its worker without asking the root", ctx do
      start_partitions(ctx.root, 1)

      :sys.replace_state(ctx.root, fn state ->
        Process.delete(Routes)
        state
      end)

      assert Producer.send(:orders, "payload", client: ctx.client) == {:ok, 0}
    end

    test "waits for the topology to be discovered", ctx do
      assert Producer.send(:orders, "payload", client: ctx.client) == {:error, :not_ready}

      task = Utils.start_waiting(fn -> Producer.send(:orders, "payload", client: ctx.client, timeout: 5_000) end)
      start_partitions(ctx.root, 1)

      assert Task.await(task) == {:ok, 0}
    end

    test "follows the name to a producer that replaced the first", ctx do
      start_partitions(ctx.root, 1)
      Supervisor.stop(ctx.root)
      assert_receive :routing_resolution_started
      {:ok, replacement} = Client.lookup(:producers, :orders, ctx.client)
      start_partitions(replacement, 1)

      assert Producer.send(:orders, "payload", client: ctx.client) == {:ok, 0}
    end

    test "is not ready while the producer is starting", ctx do
      starting = fn ->
        Process.put(:"$initial_call", {:supervisor, Root, 1})
        {:ok, _owner} = Registry.register(ctx.registry, :starting, nil)
      end

      start_supervised!({Agent, starting})

      assert Producer.send(:starting, "payload", client: ctx.client) == {:error, :not_ready}
    end
  end

  describe "stop/2" do
    test "rejects a worker pid without stopping it" do
      worker = start_supervised!({Agent, fn -> :worker end})

      assert Producer.stop(worker) == {:error, :not_found}
      assert Process.alive?(worker)
    end
  end

  describe "partition routing" do
    test "does not wait for a supervisor" do
      root = start_routing_topology()
      start_partitions(root, 1)
      for supervisor <- [partition_supervisor(root, 0), root], do: :sys.suspend(supervisor)

      task = Task.async(fn -> Producer.send(root, "payload") end)
      assert Task.yield(task, 1_000) == {:ok, {:ok, 0}}
    end

    test "follows a worker through the restart of its supervisor, in the entry it had" do
      root = start_routing_topology(gate: self())
      send(Utils.controller(root), {:resolve, 1})
      assert_receive {:starting, worker}
      send(worker, :start)
      :sys.get_state(Utils.controller(root))
      {_key, routes} = Process.info(root, {:dictionary, Routes})
      entries = :ets.info(routes, :size)
      partition = partition_supervisor(root, 0)

      Process.exit(partition, :kill)
      assert_receive {:starting, replacement}
      send(replacement, :start)
      assert partition_supervisor(root, 0) != partition

      assert Producer.send(root, "payload") == {:ok, 0}
      assert :ets.info(routes, :size) == entries

      Supervisor.stop(root)
      assert :ets.info(routes) == :undefined
    end

    test "keeps a replacement when the worker it replaced finishes starting later" do
      root = start_routing_topology(gate: self())
      send(Utils.controller(root), {:resolve, 1})
      assert_receive {:starting, first}
      send(first, :start)
      :sys.get_state(Utils.controller(root))
      partition = partition_supervisor(root, 0)

      Process.exit(first, :kill)
      assert_receive {:starting, late}
      Process.exit(partition, :kill)
      assert_receive {:starting, replacement}
      send(replacement, :start)
      assert partition_supervisor(root, 0) != partition

      ref = Process.monitor(late)
      send(late, :start)
      assert_receive {:DOWN, ^ref, :process, ^late, _reason}

      assert Routes.find(root, nil) == {:ok, {replacement, false}}
    end

    test "keeps the old modulus when a failed growth is followed by the old partition count" do
      refuses = :atomics.new(1, [])
      :atomics.put(refuses, 1, 5)
      root = start_routing_topology(refuses: refuses)
      start_partitions(root, 4)
      partition_key = key_for_partition(4, 5, :murmur3_32)

      controller = Utils.controller(root)
      ref = Process.monitor(controller)
      send(controller, :discover)
      send(controller, {:resolve, 6})
      assert_receive {:DOWN, ^ref, :process, ^controller, {:partition_start_failed, 5, _reason}}
      for _resolution <- 1..2, do: assert_receive(:routing_resolution_started)
      assert is_pid(partition_supervisor(root, 4))

      start_partitions(root, 4)

      assert Producer.send(root, "payload", partition_key: partition_key) ==
               {:ok, Hash.partition(:murmur3_32, partition_key, 4)}
    end

    test "finds a worker as soon as it has started" do
      root = start_routing_topology(worker: Worker, compression: :none, startup_delay_ms: 60_000, startup_jitter_ms: 0)
      assert Routes.find(root, nil) == {:error, :not_ready}

      start_partitions(root, 1)
      worker = Topology.partition_worker(partition_supervisor(root, 0))
      assert Routes.find(root, nil) == {:ok, {worker, false}}
    end

    test "is not ready while its root is starting" do
      starting = start_supervised!({Agent, fn -> Process.put(:"$initial_call", {:supervisor, Root, 1}) end})

      assert Producer.send(starting, "payload") == {:error, :not_ready}
    end

    test "refuses a consumer" do
      root = start_routing_topology(kind: :consumers)
      start_partitions(root, 1)

      assert Producer.send(root, "payload") == {:error, :not_found}
    end

    test "keeps the old modulus until every partition of a growing topology has started" do
      refuses = :atomics.new(1, [])
      :atomics.put(refuses, 1, 5)
      root = start_routing_topology(refuses: refuses)
      start_partitions(root, 4)

      partition_key = key_for_partition(4, 6, :murmur3_32)

      assert Producer.send(root, "payload", partition_key: partition_key) ==
               {:ok, Hash.partition(:murmur3_32, partition_key, 4)}

      controller = Utils.controller(root)
      ref = Process.monitor(controller)
      send(controller, :discover)
      send(controller, {:resolve, 6})
      assert_receive {:DOWN, ^ref, :process, ^controller, {:partition_start_failed, 5, _reason}}
      # The poll above, then the one that the restarted controller begins with.
      for _resolution <- 1..2, do: assert_receive(:routing_resolution_started)
      assert is_pid(partition_supervisor(root, 4))

      assert Producer.send(root, "payload", partition_key: partition_key) ==
               {:ok, Hash.partition(:murmur3_32, partition_key, 4)}

      :atomics.put(refuses, 1, -1)
      start_partitions(root, 6)

      assert Producer.send(root, "payload", partition_key: partition_key) ==
               {:ok, Hash.partition(:murmur3_32, partition_key, 6)}
    end

    test "routes a key under murmur3_32 by default" do
      root = start_routing_topology()
      start_partitions(root, 8)

      for candidate <- 0..20 do
        key = "key-#{candidate}"

        assert Producer.send(root, "payload", partition_key: key) ==
                 {:ok, Hash.partition(:murmur3_32, key, 8)}
      end
    end

    test "routes a key under the configured hashing scheme" do
      root = start_routing_topology(hashing_scheme: :java_string_hash)
      start_partitions(root, 8)

      for candidate <- 0..20 do
        key = "key-#{candidate}"

        assert Producer.send(root, "payload", partition_key: key) ==
                 {:ok, Hash.partition(:java_string_hash, key, 8)}
      end
    end

    test "routes a key exactly as 2.x did under :phash2_legacy" do
      root = start_routing_topology(hashing_scheme: :phash2_legacy)
      start_partitions(root, 8)

      for candidate <- 0..20 do
        key = "key-#{candidate}"

        assert Producer.send(root, "payload", partition_key: key) ==
                 {:ok, :erlang.phash2(key, 8)}
      end
    end

    test "raises on a non-binary key rather than reporting it as a dead producer" do
      root = start_routing_topology()
      start_partitions(root, 8)

      assert_raise ArgumentError, ~r/:partition_key must be a binary/, fn ->
        Producer.send(root, "payload", partition_key: :tenant_a)
      end
    end
  end

  defp send_message(module, producer, message), do: module.send(producer, message, [])

  defp supervisor_pid do
    start_supervised!(%{
      id: :supervisor,
      start: {Supervisor, :start_link, [[], [strategy: :one_for_one]]},
      type: :supervisor
    })
  end

  defp start_routing_topology(extra_opts \\ []) do
    test_pid = self()

    {registry, extra_opts} =
      Keyword.pop_lazy(extra_opts, :registry, fn -> :"producer-routing-registry-#{System.unique_integer([:positive])}" end)

    start_supervised!({Registry, keys: :unique, name: registry})

    resolver = fn _topic, _opts ->
      send(test_pid, :routing_resolution_started)

      receive do
        {:resolve, partitions} -> {:ok, partitions}
      end
    end

    opts =
      Keyword.merge(
        [
          topic: "persistent://public/default/routing",
          name: "routing-producer",
          client: :test,
          partition_discovery_interval_ms: false
        ],
        extra_opts
      )

    {kind, opts} = Keyword.pop(opts, :kind, :producers)
    {worker, opts} = Keyword.pop(opts, :worker, RoutingWorker)
    registration = [name: {:via, Registry, {registry, Keyword.fetch!(opts, :name)}}]

    root =
      start_supervised!(%{
        id: {:routing_topology, System.unique_integer([:positive])},
        start: {Root, :start_link, [worker, registration, kind, opts, [resolver: resolver]]},
        type: :supervisor
      })

    assert_receive :routing_resolution_started
    root
  end

  defp start_echo_topology(opts) do
    root = start_routing_topology([worker: EchoWorker] ++ opts)
    start_partitions(root, 1)
    root
  end

  defp partition_supervisor(root, index) do
    {_id, supervisor, _type, _modules} = root |> Supervisor.which_children() |> List.keyfind({:partition, index}, 0)
    supervisor
  end

  defp start_partitions(root, count) do
    controller = Utils.controller(root)
    send(controller, {:resolve, count})
    # Answers once the controller has added the partitions.
    :sys.get_state(controller)
  end

  defp key_for_partition(partition, partitions, scheme) do
    0
    |> Stream.iterate(&(&1 + 1))
    |> Enum.find_value(fn candidate ->
      key = "key-#{candidate}"
      if Hash.partition(scheme, key, partitions) == partition, do: key
    end)
  end
end
