defmodule Pulsar.TopologyTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import TelemetryTest

  alias Pulsar.Client
  alias Pulsar.Test.Support.Utils
  alias Pulsar.Topology
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  setup [:telemetry_listen]

  defmodule Owner do
    @moduledoc false
    use GenServer

    def start_link(_), do: GenServer.start_link(__MODULE__, nil)
    def spawn_child(pid), do: GenServer.call(pid, :spawn_child)

    @impl true
    def init(nil), do: {:ok, nil}

    @impl true
    def handle_call(:spawn_child, _from, state) do
      opts = [
        topic: "persistent://public/default/t",
        name: "owner-root-#{System.unique_integer([:positive])}",
        client: :test,
        partition_discovery_interval_ms: false
      ]

      {:ok, root} =
        Root.start_link(StubWorker, [], :consumers, opts, resolver: fn _topic, _opts -> Process.sleep(:infinity) end)

      {:reply, root, state}
    end
  end

  describe "stop/1 when the first ancestor is not a supervisor" do
    # Started with start_link/1 from an ordinary process, $ancestors heads with the caller.
    # Asking it to terminate_child crashes it on an unmatched call.
    test "stops the resource without disturbing its caller" do
      {:ok, owner} = Owner.start_link(nil)
      resource = Owner.spawn_child(owner)
      ref = Process.monitor(owner)

      assert Topology.stop(resource) == :ok
      refute Process.alive?(resource)

      refute_receive {:DOWN, ^ref, :process, _pid, _reason}, 200
      assert Process.alive?(owner)
    end
  end

  describe "stop/1" do
    test "removes the resource from the supervisor that owns it" do
      owner = start_dynamic_supervisor()
      {:ok, resource} = DynamicSupervisor.start_child(owner, topology_spec(StubWorker))

      assert Topology.stop(resource) == :ok
      refute Process.alive?(resource)
      assert DynamicSupervisor.which_children(owner) == []
    end
  end

  defp start_dynamic_supervisor do
    start_supervised!(%{
      id: {:dynamic_supervisor, System.unique_integer([:positive])},
      start: {DynamicSupervisor, :start_link, [[strategy: :one_for_one]]},
      type: :supervisor
    })
  end

  defmodule StubWorker do
    @moduledoc false
    use Agent

    def start_link(opts), do: Agent.start_link(fn -> Keyword.fetch!(opts, :topic) end)
  end

  defmodule TransientWorker do
    @moduledoc false
    use Agent

    def child_spec(opts) do
      %{
        id: __MODULE__,
        start: {__MODULE__, :start_link, [opts]},
        restart: :transient,
        type: :worker
      }
    end

    def start_link(opts), do: Agent.start_link(fn -> Keyword.fetch!(opts, :topic) end)
  end

  defmodule PartitionFourFails do
    @moduledoc false
    use Agent

    def start_link(opts) do
      topic = Keyword.fetch!(opts, :topic)

      if String.ends_with?(topic, "-partition-4") do
        {:error, :partition_four_failed}
      else
        Agent.start_link(fn -> topic end)
      end
    end
  end

  defmodule CrashingWorker do
    @moduledoc false
    use Agent

    # Costs a round trip before failing, the way a real one does: failing instantly exhausts every
    # budget above it, taking milliseconds does not.
    def start_link(_opts), do: {:ok, spawn_link(fn -> Process.sleep(5) && exit(:crashed) end)}
  end

  defmodule OptsWorker do
    @moduledoc false
    use Agent

    def start_link(opts), do: Agent.start_link(fn -> opts end)
  end

  defmodule ReportingOptsWorker do
    @moduledoc false
    use Agent

    def start_link(opts) do
      Agent.start_link(fn ->
        send(Keyword.fetch!(opts, :report_starts_to), {:opts_worker_started, opts})
        opts
      end)
    end
  end

  defmodule FacadeWorker do
    @moduledoc false
    use GenServer

    def start_link(_opts), do: GenServer.start_link(__MODULE__, nil)

    @impl true
    def init(nil), do: {:ok, nil}

    @impl true
    def handle_cast({:send_message, _message, _opts, from}, state) do
      GenServer.reply(from, {:error, :not_ready})
      {:noreply, state}
    end

    @impl true
    def handle_call({:send_flow, _permits}, _from, state) do
      {:reply, {:error, :no_consumers_available}, state}
    end
  end

  defmodule ForwardingWorker do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, Keyword.fetch!(opts, :forward_to))

    @impl true
    def init(forward_to), do: {:ok, forward_to}

    @impl true
    def handle_call(request, from, forward_to) do
      send(forward_to, {request, self(), from})
      {:noreply, forward_to}
    end
  end

  defmodule DisappearingSupervisor do
    @moduledoc false

    def start_link(reason) do
      pid =
        spawn_link(fn ->
          receive do
            _message -> exit(reason)
          end
        end)

      {:ok, pid}
    end
  end

  @topic "persistent://public/default/t"
  @name "#{@topic}-producer"

  defp start_topology(partitions) do
    resolver = fn _topic, _opts -> {:ok, partitions} end
    {root, registry} = start_async_topology(resolver)

    :ok = Topology.await_ready(root, 1_000)

    {root, registry}
  end

  defp start_async_topology(resolver, opts \\ [], controller_opts \\ []) do
    {worker, controller_opts} = Keyword.pop(controller_opts, :worker, StubWorker)
    {kind, controller_opts} = Keyword.pop(controller_opts, :kind, :consumers)

    {registry, controller_opts} =
      Keyword.pop_lazy(controller_opts, :registry, fn -> :"registry-#{System.unique_integer([:positive])}" end)

    start_supervised!({Registry, keys: :unique, name: registry})

    topology_opts =
      Keyword.merge(
        [
          topic: @topic,
          name: @name,
          client: :test,
          partition_discovery_interval_ms: false
        ],
        opts
      )

    registration = [name: {:via, Registry, {registry, Keyword.fetch!(topology_opts, :name)}}]
    controller_opts = Keyword.put(controller_opts, :resolver, resolver)

    root =
      start_supervised!(%{
        id: {:root, System.unique_integer([:positive])},
        start: {Root, :start_link, [worker, registration, kind, topology_opts, controller_opts]},
        type: :supervisor
      })

    {root, registry}
  end

  describe "granting permits through a consumer root" do
    setup do
      resolver = fn _topic, _opts -> {:ok, 3} end
      {root, _registry} = start_async_topology(resolver, [forward_to: self()], worker: ForwardingWorker)
      :ok = Topology.await_ready(root, 1_000)

      %{root: root, workers: Topology.workers(root)}
    end

    test "grants every other worker its permits after one refuses", %{root: root, workers: workers} do
      grant = Task.async(fn -> Pulsar.Consumer.send_flow(root, 1) end)

      assert_receive {{:send_flow, 1}, refusing, from}
      GenServer.reply(from, {:error, :refused})

      assert_granted(workers -- [refusing])
      assert Task.await(grant) == {:error, :refused}
    end

    test "returns the first worker refusal even when an earlier partition is down", %{root: root} do
      [{index, _worker} | _] = Topology.partitions(root)
      :ok = Supervisor.terminate_child(root, {:partition, index})

      grant = Task.async(fn -> Pulsar.Consumer.send_flow(root, 1) end)

      assert_receive {{:send_flow, 1}, _worker, first}
      GenServer.reply(first, {:error, :not_ready})
      assert_receive {{:send_flow, 1}, _worker, second}
      GenServer.reply(second, {:error, :refused})

      assert Task.await(grant) == {:error, :not_ready}
    end

    test "grants every other worker its permits after one exits", %{root: root, workers: workers} do
      grant = Task.async(fn -> Pulsar.Consumer.send_flow(root, 1) end)

      assert_receive {{:send_flow, 1}, exiting, _from}
      Process.exit(exiting, :kill)

      assert_granted(workers -- [exiting])
      assert {:error, {:killed, _call}} = Task.await(grant)
    end

    defp assert_granted([_, _] = workers) do
      granted =
        for _worker <- workers do
          assert_receive {{:send_flow, 1}, worker, from}
          GenServer.reply(from, :ok)
          worker
        end

      assert Enum.sort(granted) == Enum.sort(workers)
    end
  end

  describe "asynchronous initialization" do
    test "waits the full timeout for a missing name and caps the last backoff" do
      # The first three waits would be 64, 170 and 410 ms without the cap.
      :rand.seed(:exsss, {4, 2, 3})
      timeout = 300
      started = System.monotonic_time(:millisecond)

      assert Pulsar.Consumer.await_ready(:missing, client: :missing_client, timeout: timeout) == {:error, :not_found}

      elapsed = System.monotonic_time(:millisecond) - started
      assert elapsed >= timeout
      assert elapsed <= timeout + 50
    end

    test "a named wait follows a replacement root even with an infinite timeout" do
      client = :readiness_replacement
      registry = Client.registry(:consumers, client)
      resolver = fn _topic, _opts -> {:ok, 1} end

      opts = [client: client, forward_to: self()]
      {root, ^registry} = start_async_topology(resolver, opts, worker: ForwardingWorker, registry: registry)

      waiter = Task.async(fn -> Pulsar.Consumer.await_ready(@name, client: client, timeout: :infinity) end)
      assert_receive {:ready?, worker, _first}
      :ok = Supervisor.stop(root)

      assert_receive {:ready?, replacement, from}
      refute replacement == worker
      GenServer.reply(from, true)
      assert Task.await(waiter) == :ok
    end

    test "a slow worker reply counts against the timeout of the next readiness check" do
      resolver = fn _topic, _opts -> {:ok, 1} end
      {root, _registry} = start_async_topology(resolver, [forward_to: self()], worker: ForwardingWorker)
      waiter = Task.async(fn -> Pulsar.Consumer.await_ready(root, timeout: 500) end)

      assert_receive {:ready?, worker, first}
      refute Task.yield(waiter, 250)
      GenServer.reply(first, false)
      assert_receive {:ready?, ^worker, _second}
      assert Task.yield(waiter, 350) == {:ok, {:error, :timeout}}
    end

    test "await_ready/2 waits for discovery and respects its timeout" do
      test_pid = self()

      resolver = fn _topic, _opts ->
        send(test_pid, {:resolution_started, self()})

        receive do
          :resolve -> {:ok, 2}
        end
      end

      {root, _registry} = start_async_topology(resolver)

      assert_receive {:resolution_started, discovery}
      assert Topology.await_ready(root, 25) == {:error, :timeout}

      waiter = Task.async(fn -> Topology.await_ready(root, 1_000) end)
      send(discovery, :resolve)

      assert Task.await(waiter) == :ok
      assert length(Topology.partitions(root)) == 2
    end

    for target <- [:root, :controller, :partition] do
      test "consumer readiness respects its timeout while the #{target} supervisor is suspended" do
        {root, _registry} = start_topology(1)

        target =
          case unquote(target) do
            :root -> root
            :controller -> Utils.controller(root)
            :partition -> Map.fetch!(partition_supervisors(root), 0)
          end

        :ok = :sys.suspend(target)

        try do
          waiter = Task.async(fn -> Pulsar.Consumer.await_ready(root, timeout: 25) end)
          assert Task.yield(waiter, 250) == {:ok, {:error, :timeout}}
        after
          :ok = :sys.resume(target)
        end
      end
    end

    test "consumer readiness skips later supervisors when an earlier partition is unavailable" do
      {root, _registry} = start_topology(2)

      [{first_id, _first, :supervisor, _}, {_later_id, later, :supervisor, _}] =
        Enum.filter(Supervisor.which_children(root), &match?({{:partition, _}, _, :supervisor, _}, &1))

      :ok = Supervisor.terminate_child(root, first_id)
      :ok = :sys.suspend(later)

      try do
        waiter = Task.async(fn -> Pulsar.Consumer.await_ready(root, timeout: 25) end)
        assert Task.yield(waiter, 250) == {:ok, {:error, :timeout}}

        {:messages, messages} = Process.info(later, :messages)
        refute Enum.any?(messages, &match?({:"$gen_call", _, :which_children}, &1))
      after
        :ok = :sys.resume(later)
      end
    end

    test "await_ready/2 rejects a stale pid" do
      root = spawn(fn -> :ok end)
      ref = Process.monitor(root)
      assert_receive {:DOWN, ^ref, :process, ^root, _reason}

      waiter = Task.async(fn -> Topology.await_ready(root, :infinity) end)
      assert Task.await(waiter) == {:error, :not_found}
    end

    test "await_ready/3 does not answer for a root of the other kind" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 0} end, [], kind: :producers)
      :ok = Topology.await_ready(root, 1_000)

      assert Topology.await_ready(root, :consumers, timeout: 100) == {:error, :not_found}

      :ok = :sys.suspend(root)

      try do
        waiter = Task.async(fn -> Pulsar.Consumer.await_ready(root, timeout: 0) end)
        assert Task.yield(waiter, 250) == {:ok, {:error, :not_found}}
      after
        :ok = :sys.resume(root)
      end
    end

    test "starts and registers the stable root before metadata resolves" do
      test_pid = self()

      resolver = fn _topic, _opts ->
        send(test_pid, {:resolution_started, self()})

        receive do
          :resolve -> {:ok, 2}
        end
      end

      {root, registry} = start_async_topology(resolver)

      assert_receive {:resolution_started, resolver_pid}
      assert Process.alive?(root)
      assert [{^root, _value}] = Registry.lookup(registry, @name)
      assert Topology.partitions(root) == []
      assert Topology.workers(root) == []

      send(resolver_pid, :resolve)

      :ok = Topology.await_ready(root, 1_000)
      assert length(Topology.partitions(root)) == 2
    end

    test "retries failed initialization without blocking the topology" do
      attempts = start_supervised!({Agent, fn -> 0 end})

      resolver = fn _topic, _opts ->
        attempt = Agent.get_and_update(attempts, &{&1, &1 + 1})
        if attempt == 0, do: {:error, :no_broker_available}, else: {:ok, 3}
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert Agent.get(attempts, & &1) >= 2
      assert length(Topology.partitions(root)) == 3
    end

    test "retries wrapped ServiceNotReady metadata failures" do
      attempts = start_supervised!({Agent, fn -> 0 end})

      resolver = fn _topic, _opts ->
        case Agent.get_and_update(attempts, &{&1, &1 + 1}) do
          0 -> {:error, {:partition_metadata_check_failed, :ServiceNotReady}}
          _later -> {:ok, 1}
        end
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert Agent.get(attempts, & &1) >= 2
    end

    test "retries a metadata lookup the broker refuses, whatever its reason, from the same controller" do
      askers = start_supervised!({Agent, fn -> [] end})

      resolver = fn _topic, _opts ->
        asker = self()

        case Agent.get_and_update(askers, &{&1, [asker | &1]}) do
          [] -> {:error, {:partition_metadata_check_failed, {:AuthorizationError, "denied"}}}
          _later -> {:ok, 1}
        end
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert [controller, controller | _later] = Agent.get(askers, &Enum.reverse/1)
    end

    test "retries connection loss during metadata discovery" do
      attempts = start_supervised!({Agent, fn -> 0 end})

      resolver = fn _topic, _opts ->
        case Agent.get_and_update(attempts, &{&1, &1 + 1}) do
          0 -> {:error, :connection_lost}
          _later -> {:ok, 1}
        end
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert Agent.get(attempts, & &1) >= 2
    end

    test "retries when the selected broker disappears during the metadata call" do
      attempts = start_supervised!({Agent, fn -> 0 end})

      resolver = fn _topic, _opts ->
        case Agent.get_and_update(attempts, &{&1, &1 + 1}) do
          0 -> exit({:noproc, {:gen_statem, :call, [self(), :metadata, 5_000]}})
          _later -> {:ok, 1}
        end
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert Agent.get(attempts, & &1) >= 2
    end

    test "logs and ignores a message it does not expect" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 0} end)
      :ok = Topology.await_ready(root, 1_000)
      controller = Utils.controller(root)

      log =
        capture_log(fn ->
          send(controller, :unexpected)
          :sys.get_state(controller)
        end)

      assert log =~ "received an unexpected message: :unexpected"
      assert Process.alive?(controller)
      assert Utils.controller(root) == controller
    end

    test "stops discovery when the resolver fails rather than answers" do
      failures = [
        {fn _topic, _opts -> {:ok, :invalid} end, {:invalid_partition_count, :invalid}},
        {fn _topic, _opts -> raise "resolver bug" end, {:resolver_failed, :error, %RuntimeError{message: "resolver bug"}}}
      ]

      for {resolver, expected} <- failures do
        assert_controller_stops(resolver, expected)
      end
    end

    test "a false polling interval still performs initial discovery exactly once" do
      test_pid = self()

      resolver = fn _topic, _opts ->
        send(test_pid, :resolved)
        {:ok, 0}
      end

      {root, _registry} = start_async_topology(resolver)

      :ok = Topology.await_ready(root, 1_000)
      assert_receive :resolved
      refute_receive :resolved, 150
      assert [{0, worker}] = Topology.partitions(root)
      assert is_pid(worker)
    end

    test "a producer topology starts one worker per partition" do
      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 3} end, [],
          worker: OptsWorker,
          kind: :producers
        )

      :ok = Topology.await_ready(root, 1_000)

      partitions = Topology.partitions(root)
      assert length(partitions) == 3
      assert Enum.all?(partitions, fn {_index, worker} -> is_pid(worker) end)
    end

    @tag telemetry_listen: [[:pulsar, :topology, :discovery, :stop]]
    test "stops metadata polling for a non-partitioned topic" do
      test_pid = self()
      topic = "#{@topic}-non-partitioned-polling"

      resolver = fn resolved_topic, _opts ->
        send(test_pid, {:resolved, resolved_topic})
        {:ok, 0}
      end

      {root, _registry} =
        start_async_topology(
          resolver,
          topic: topic,
          name: "#{topic}-producer",
          partition_discovery_interval_ms: 10
        )

      :ok = Topology.await_ready(root, 1_000)
      assert_receive {:resolved, ^topic}

      assert_receive {:telemetry_event,
                      %{
                        event: [:pulsar, :topology, :discovery, :stop],
                        metadata: %{
                          topic: ^topic,
                          client: :test,
                          success: true,
                          partition_count: 0
                        }
                      }}

      refute_receive {:resolved, ^topic}, 300
    end

    @tag telemetry_listen: [[:pulsar, :topology, :reconciliation, :stop]]
    test "periodically reconciles partitions added after initialization" do
      test_pid = self()
      responses = start_supervised!({Agent, fn -> [2, 4, 2, 0] end})

      resolver = fn _topic, _opts ->
        partitions =
          Agent.get_and_update(responses, fn
            [current] -> {current, [current]}
            [current | rest] -> {current, rest}
          end)

        send(test_pid, {:resolved, partitions})
        {:ok, partitions}
      end

      {root, _registry} = start_async_topology(resolver, partition_discovery_interval_ms: 10)

      :ok = Topology.await_ready(root, 1_000)

      for {desired, count, added} <- [{2, 2, [0, 1]}, {4, 4, [2, 3]}, {2, 4, []}, {0, 4, []}] do
        assert_receive {:resolved, ^desired}

        assert_receive {:telemetry_event,
                        %{
                          metadata: %{
                            desired_partition_count: ^desired,
                            partition_count: ^count,
                            added_partitions: ^added,
                            success: true
                          }
                        }}
      end

      assert length(Topology.partitions(root)) == 4
    end

    test "a non-partitioned topic keeps its worker and refuses a switch to partitions" do
      {root, _registry} = start_topology(0)
      [{0, worker}] = Topology.partitions(root)

      assert {:ok, %{partition_count: 0, added_partitions: []}} = Root.reconcile(root, 0, %{})
      assert {:error, {:incompatible_topology, :non_partitioned, 2}} = Root.reconcile(root, 2, %{})
      assert Topology.partitions(root) == [{0, worker}]
    end

    test "refuses a tree with both a non-partitioned topic and a partition" do
      {root, _registry} = start_topology(0)
      {:ok, spec} = :supervisor.get_childspec(root, {:topic, :non_partitioned})
      {:ok, _partition} = Supervisor.start_child(root, %{spec | id: {:partition, 0}})

      assert {:error, :inconsistent_topology} = Root.reconcile(root, 2, %{})
    end

    test "adds missing partitions in order, so a failure leaves no gap" do
      {root, _registry} = start_topology(4)

      opts = [
        topic: @topic,
        name: @name,
        client: :test,
        partition_discovery_interval_ms: false
      ]

      config = %{worker: PartitionFourFails, kind: :consumers, opts: opts}

      assert {:error, {:partition_start_failed, 4, _reason}} =
               Root.reconcile(root, 6, config)

      assert root
             |> Topology.partitions()
             |> Enum.map(&elem(&1, 0))
             |> Enum.sort() == [0, 1, 2, 3]
    end

    test "facade operations do not wait for an in-flight metadata poll" do
      test_pid = self()
      resolutions = start_supervised!({Agent, fn -> 0 end})

      resolver = fn _topic, _opts ->
        case Agent.get_and_update(resolutions, &{&1, &1 + 1}) do
          0 ->
            {:ok, 1}

          _later ->
            send(test_pid, {:resolution_started, self()})

            receive do
              :resolve -> {:ok, 1}
            end
        end
      end

      {root, _registry} =
        start_async_topology(resolver, [partition_discovery_interval_ms: 10], worker: FacadeWorker)

      :ok = Topology.await_ready(root, 1_000)
      assert_receive {:resolution_started, discovery}, 1_000

      operations =
        Task.async(fn ->
          {
            Pulsar.Producer.send(root, "payload"),
            Pulsar.Consumer.send_flow(root, 1),
            Pulsar.Consumer.topic(root)
          }
        end)

      try do
        assert Task.yield(operations, 500) ==
                 {:ok,
                  {
                    {:error, :not_found},
                    {:error, :no_consumers_available},
                    @topic
                  }}
      after
        send(discovery, :resolve)
      end
    end

    # Regression for #198: a partition whose spec is present but not running is accounted for,
    # and reconciliation has to leave it alone rather than start it over on the next poll.
    test "leaves a partition that is down where it is, while its siblings keep running" do
      {root, _registry} = start_topology(2)

      partitions = Map.new(Topology.partitions(root))
      stopped = Map.fetch!(partitions, 0)
      surviving = Map.fetch!(partitions, 1)

      ref = Process.monitor(stopped)
      :ok = Supervisor.terminate_child(root, {:partition, 0})
      assert_receive {:DOWN, ^ref, :process, ^stopped, _reason}

      discovery = Utils.controller(root)
      for _poll <- 1..3, do: send(discovery, :discover)
      assert GenServer.call(discovery, :status) == {:ready, {:partitioned, 2}}

      assert Process.alive?(root)
      assert Map.new(Topology.partitions(root)) == %{0 => :undefined, 1 => surviving}
    end

    test "stopping a topology takes its workers with it" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 2} end, partition_discovery_interval_ms: 10)

      :ok = Topology.await_ready(root, 1_000)

      assert [{0, first}, {1, second}] = Enum.sort(Topology.partitions(root))
      assert is_pid(first)
      assert is_pid(second)

      refs = Map.new([root, first, second], &{Process.monitor(&1), &1})

      assert Topology.stop(root) == :ok

      for {ref, pid} <- refs, do: assert_receive({:DOWN, ^ref, :process, ^pid, _reason}, 1_000)
    end
  end

  describe "propagation" do
    test "restarts a worker that crashes, leaving its partition supervisor and root alone" do
      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 0} end, [report_starts_to: self()], worker: ReportingOptsWorker)

      :ok = Topology.await_ready(root, 1_000)
      assert_receive {:opts_worker_started, _opts}

      [{0, worker}] = Topology.partitions(root)
      supervisors = partition_supervisors(root)
      root_ref = Process.monitor(root)

      Process.exit(worker, :kill)
      assert_receive {:opts_worker_started, _opts}

      refute_received {:DOWN, ^root_ref, :process, ^root, _reason}
      assert [{0, restarted}] = Topology.partitions(root)
      assert restarted != worker
      assert partition_supervisors(root) == supervisors
    end

    test "stops a worker and leaves its root running while a sibling remains" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 2} end)
      :ok = Topology.await_ready(root, 1_000)

      partitions = Map.new(Topology.partitions(root))
      worker = Map.fetch!(partitions, 0)
      sibling = Map.fetch!(partitions, 1)

      ref = Process.monitor(worker)
      assert Topology.stop(worker) == :ok
      assert_receive {:DOWN, ^ref, :process, ^worker, _reason}, 1_000

      assert Process.alive?(root)
      assert Process.alive?(sibling)
      assert Map.new(Topology.partitions(root)) == %{0 => :undefined, 1 => sibling}
    end

    test "a transient worker that finishes normally stays absent under permanent boundaries" do
      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 0} end, [], worker: TransientWorker)

      :ok = Topology.await_ready(root, 1_000)
      [{0, worker}] = Topology.partitions(root)

      ref = Process.monitor(worker)
      :ok = Agent.stop(worker, :normal)
      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}

      assert Process.alive?(root)
      assert Topology.partitions(root) == [{0, :undefined}]
      assert Topology.workers(root) == []
      assert Pulsar.Consumer.send_flow(root, 1) == {:error, :no_consumers_available}
    end

    test "leaves nothing behind once the resource has been stopped" do
      client = start_dynamic_supervisor()
      {:ok, root} = DynamicSupervisor.start_child(client, topology_spec(StubWorker))

      :ok = Topology.await_ready(root, 1_000)
      [{0, worker}] = Topology.partitions(root)
      discovery = Utils.controller(root)

      refs = Map.new([root, worker, discovery], &{Process.monitor(&1), &1})

      assert Topology.stop(root) == :ok

      for {ref, pid} <- refs, do: assert_receive({:DOWN, ^ref, :process, ^pid, _reason}, 1_000)

      assert DynamicSupervisor.which_children(client) == []
    end

    test "stops a producer topology the same way" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 2} end, [], kind: :producers)

      :ok = Topology.await_ready(root, 1_000)
      root_ref = Process.monitor(root)

      assert Topology.stop(root) == :ok

      assert_receive {:DOWN, ^root_ref, :process, ^root, _reason}, 1_000
    end

    test "losing every worker at once costs each partition one restart, whatever the partition count" do
      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 12} end, [report_starts_to: self()], worker: ReportingOptsWorker)

      :ok = Topology.await_ready(root, 1_000)
      for _partition <- 1..12, do: assert_receive({:opts_worker_started, _opts})

      supervisors = partition_supervisors(root)
      workers = for {_index, worker} <- Topology.partitions(root), do: worker
      root_ref = Process.monitor(root)

      for worker <- workers, do: Process.exit(worker, :kill)
      for _partition <- 1..12, do: assert_receive({:opts_worker_started, _opts})

      refute_received {:DOWN, ^root_ref, :process, ^root, _reason}
      assert partition_supervisors(root) == supervisors
      assert Enum.all?(Topology.partitions(root), fn {_index, worker} -> is_pid(worker) and worker not in workers end)
    end

    test "a resource that cannot stay up escalates to its client instead of disappearing" do
      Process.flag(:trap_exit, true)
      {:ok, client} = DynamicSupervisor.start_link(strategy: :one_for_one, max_restarts: 1, max_seconds: 5)
      ref = Process.monitor(client)

      {:ok, _root} = DynamicSupervisor.start_child(client, topology_spec(CrashingWorker))

      # Escalation must not depend on how fast the failure comes back, hence the round trip above.
      assert_receive {:DOWN, ^ref, :process, ^client, :shutdown}, 30_000
    end
  end

  describe "worker options" do
    test "gives a partition worker its own topic alongside the configured one" do
      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 3} end, [], worker: OptsWorker)
      :ok = Topology.await_ready(root, 1_000)

      for {index, opts} <- worker_opts(root) do
        assert Keyword.fetch!(opts, :topic) == Pulsar.Topic.partition(@topic, index)
        assert Keyword.fetch!(opts, :base_topic) == @topic
        assert Keyword.fetch!(opts, :partition) == index
        assert Keyword.fetch!(opts, :name) == "#{Pulsar.Topic.partition(@name, index)}-1"
      end
    end

    test "leaves a non-partitioned worker on the configured topic and preserves its broker name" do
      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 0} end, [name: :named_worker], worker: OptsWorker)

      :ok = Topology.await_ready(root, 1_000)

      assert [{0, opts}] = worker_opts(root)
      assert Keyword.fetch!(opts, :topic) == @topic
      assert Keyword.fetch!(opts, :base_topic) == @topic
      assert Keyword.fetch!(opts, :partition) == nil
      assert Keyword.fetch!(opts, :name) == "named_worker-1"
    end

    test "sequential named consumers can share the same slot for each partition" do
      client = :topology_named_consumers
      start_supervised!({Client, name: client, host: "pulsar://127.0.0.1:1", connections_per_broker: 2})

      [first, second] =
        for name <- [:first, :second] do
          {root, _registry} =
            start_async_topology(fn _topic, _opts -> {:ok, 4} end, [client: client, name: name], worker: OptsWorker)

          :ok = Topology.await_ready(root, 1_000)
          Map.new(worker_opts(root), fn {index, opts} -> {index, Keyword.fetch!(opts, :connection_slot)} end)
        end

      assert map_size(first) == 4
      assert Enum.sort(Map.values(first)) == [0, 0, 1, 1]
      assert second == first
    end

    test "retains round-robin connection slots across worker and partition supervisor restarts" do
      client = :topology_connection_slots

      start_supervised!({Client, name: client, host: "pulsar://127.0.0.1:1", connections_per_broker: 3})

      {root, _registry} =
        start_async_topology(
          fn _topic, _opts -> {:ok, 4} end,
          [client: client, report_starts_to: self()],
          worker: ReportingOptsWorker
        )

      :ok = Topology.await_ready(root, 1_000)
      partitions = Topology.partitions(root)
      assignments = Map.new(worker_opts(root))
      assert assignments |> Map.values() |> Enum.map(&Keyword.fetch!(&1, :connection_slot)) |> Enum.sort() == [0, 0, 1, 2]

      for _worker <- 1..4, do: assert_receive({:opts_worker_started, _opts})

      [{index, worker} | _rest] = partitions
      opts = Map.fetch!(assignments, index)
      ref = Process.monitor(worker)

      Process.exit(worker, :kill)
      assert_receive {:DOWN, ^ref, :process, ^worker, :killed}
      assert_receive {:opts_worker_started, ^opts}

      assert {^index, restarted} = List.keyfind(Topology.partitions(root), index, 0)
      assert restarted != worker

      supervisor = Map.fetch!(partition_supervisors(root), index)
      supervisor_ref = Process.monitor(supervisor)

      Process.exit(supervisor, :kill)
      assert_receive {:DOWN, ^supervisor_ref, :process, ^supervisor, :killed}
      assert_receive {:opts_worker_started, ^opts}

      assert Map.fetch!(partition_supervisors(root), index) != supervisor
      assert Map.new(worker_opts(root)) == assignments
    end
  end

  describe "companions" do
    test "runs what a resource attaches and tells its workers what it answered" do
      attach = fn opts ->
        {Keyword.put(opts, :companion, :attached),
         [%{id: :companion, start: {Agent, :start_link, [fn -> :companion end]}}]}
      end

      {root, _registry} =
        start_async_topology(fn _topic, _opts -> {:ok, 0} end, [companions: attach], worker: OptsWorker)

      :ok = Topology.await_ready(root, 1_000)

      assert {:companion, companion, :worker, _modules} =
               root |> Supervisor.which_children() |> List.keyfind(:companion, 0)

      assert is_pid(companion)

      assert [{0, opts}] = worker_opts(root)
      assert Keyword.fetch!(opts, :companion) == :attached
    end

    # It configures the root, so a worker is started without it either way.
    test "keeps the declaration out of the options its workers are started with" do
      attach = fn opts -> {opts, []} end

      for declared <- [[companions: attach], []] do
        {root, _registry} =
          start_async_topology(fn _topic, _opts -> {:ok, 0} end, declared, worker: OptsWorker)

        :ok = Topology.await_ready(root, 1_000)

        assert [{0, opts}] = worker_opts(root)
        refute Keyword.has_key?(opts, :companions)
      end
    end
  end

  defp assert_controller_stops(resolver, expected) do
    opts = [topic: @topic, client: :test, partition_discovery_interval_ms: false]
    config = %{worker: StubWorker, kind: :consumers, opts: opts}

    assert {:ok, controller} = GenServer.start(Controller, {self(), config, [resolver: resolver]})
    ref = Process.monitor(controller)
    assert_receive {:DOWN, ^ref, :process, ^controller, ^expected}, 1_000
  end

  defp topology_spec(worker) do
    registry = :"registry-#{System.unique_integer([:positive])}"
    start_supervised!({Registry, keys: :unique, name: registry})

    opts = [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false]
    registration = [name: {:via, Registry, {registry, @name}}]
    controller_opts = [resolver: fn _topic, _opts -> {:ok, 0} end]

    %{
      id: {:root, System.unique_integer([:positive])},
      start: {Root, :start_link, [worker, registration, :consumers, opts, controller_opts]},
      restart: :permanent,
      type: :supervisor
    }
  end

  defp worker_opts(root) do
    for {index, worker} <- Topology.partitions(root) do
      {index, Agent.get(worker, & &1)}
    end
  end

  defp partition_supervisors(root) do
    root
    |> Supervisor.which_children()
    |> Enum.flat_map(fn
      {{:topic, :non_partitioned}, pid, :supervisor, _modules} -> [{0, pid}]
      {{:partition, index}, pid, :supervisor, _modules} -> [{index, pid}]
      _child -> []
    end)
    |> Map.new()
  end

  describe "workers/1" do
    test "collects the workers across every partition" do
      {root, _registry} = start_topology(3)

      topics = Enum.map(Topology.workers(root), &Agent.get(&1, fn topic -> topic end))
      assert Enum.sort(topics) == Enum.map(0..2, &Pulsar.Topic.partition(@topic, &1))
    end

    test "excludes workers belonging to a companion topology" do
      companion_topic = "#{@topic}-dead-letter"

      attach = fn opts ->
        companion_opts = Keyword.merge(opts, topic: companion_topic, name: "dead-letter-producer")
        resolver = fn _topic, _opts -> {:ok, 0} end

        companion = %{
          id: {:dead_letter, companion_topic},
          start: {Root, :start_link, [StubWorker, [], :producers, companion_opts, [resolver: resolver]]},
          type: :supervisor
        }

        {opts, [companion]}
      end

      {root, _registry} = start_async_topology(fn _topic, _opts -> {:ok, 0} end, companions: attach)
      :ok = Topology.await_ready(root, 1_000)

      [{_id, companion, :supervisor, _modules}] =
        Enum.filter(Supervisor.which_children(root), &match?({{:dead_letter, _topic}, _, _, _}, &1))

      :ok = Topology.await_ready(companion, 1_000)

      assert [worker] = Topology.workers(root)
      assert Agent.get(worker, & &1) == @topic
      assert [companion_worker] = Topology.workers(companion)
      assert Agent.get(companion_worker, & &1) == companion_topic
    end

    test "leaves out a worker that is not currently running" do
      {root, _registry} = start_topology(2)
      %{1 => sibling} = Map.new(Topology.partitions(root))
      %{0 => supervisor} = partition_supervisors(root)

      :ok = Supervisor.terminate_child(supervisor, StubWorker)

      assert Topology.workers(root) == [sibling]
    end
  end

  describe "supervisor_children/1" do
    test "tolerates a supervisor disappearing during the call" do
      supervisor =
        start_supervised!(%{
          id: :disappearing,
          start: {DisappearingSupervisor, :start_link, [:shutdown]},
          restart: :temporary,
          type: :supervisor
        })

      assert Topology.supervisor_children(supervisor) == []
    end

    test "surfaces an unexpected supervisor exit during the call" do
      supervisor =
        start_supervised!(%{
          id: :crashing,
          start: {DisappearingSupervisor, :start_link, [:unexpected]},
          restart: :temporary,
          type: :supervisor
        })

      assert catch_exit(Topology.supervisor_children(supervisor))
    end
  end

  describe "partitions/1" do
    test "pairs each index with the worker for that partition" do
      {root, registry} = start_topology(12)
      partitions = Topology.partitions(root)

      assert length(partitions) == 12
      assert [{^root, _value}] = Registry.lookup(registry, @name)

      for {index, worker} <- partitions do
        assert Agent.get(worker, & &1) == Pulsar.Topic.partition(@topic, index)
        assert Registry.lookup(registry, Pulsar.Topic.partition(@name, index)) == []
      end
    end

    test "reports a partition between lives without dropping it" do
      {root, _registry} = start_topology(3)
      :ok = Supervisor.terminate_child(root, {:partition, 1})

      assert List.keyfind(Topology.partitions(root), 1, 0) == {1, :undefined}
    end

    test "answers a non-partitioned topic with its worker at index zero" do
      {root, _registry} = start_topology(0)

      assert [{0, worker}] = Topology.partitions(root)
      assert worker != root
      assert Topology.kind(root) == :root
      assert Topology.kind(worker) == :worker
    end

    test "answers workers, partition supervisors and stale pids with no partitions or workers" do
      {root, _registry} = start_topology(0)
      [{0, worker}] = Topology.partitions(root)
      %{0 => supervisor} = partition_supervisors(root)

      assert Topology.partitions(worker) == []
      assert Topology.workers(worker) == []
      assert Topology.kind(supervisor) == :supervisor
      assert Topology.partitions(supervisor) == []
      assert Topology.workers(supervisor) == []

      stale = spawn(fn -> :ok end)
      ref = Process.monitor(stale)
      assert_receive {:DOWN, ^ref, :process, ^stale, _reason}

      assert Topology.kind(stale) == :worker
      assert Topology.partitions(stale) == []
      assert Topology.workers(stale) == []

      :ok = Topology.stop(root)
      assert Topology.workers(root) == []
    end
  end

  describe "partition_worker/1" do
    test "answers a partition supervisor that disappears during the call as restarting" do
      partition =
        start_supervised!(%{
          id: :disappearing_partition,
          start: {DisappearingSupervisor, :start_link, [:shutdown]},
          restart: :temporary,
          type: :supervisor
        })

      assert Topology.partition_worker(partition) == :restarting
    end
  end
end
