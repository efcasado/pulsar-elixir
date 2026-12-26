defmodule Pulsar.Topology do
  @moduledoc false

  # Everything asked of a resource from outside it. Changing one is Root's and Controller's.

  import Pulsar.Backoff, only: [is_stopped: 1]

  alias Pulsar.Backoff
  alias Pulsar.Client
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @await_options_schema [
    client: [type: {:or, [:atom, :pid]}, default: :default],
    timeout: [type: :timeout, default: 5_000]
  ]
  @typedoc false
  @type status ::
          :initializing
          | {:ready, :non_partitioned | {:partitioned, pos_integer()} | :scalable | :stream}

  @spec await_ready(pid(), timeout()) :: :ok | {:error, :not_found | :timeout}
  def await_ready(root, timeout) when is_pid(root) do
    await(root, nil, deadline(timeout), 0)
  end

  @spec await_ready(pid() | String.t() | atom(), :consumers | :producers, keyword()) ::
          :ok | {:error, :not_found | :timeout}
  def await_ready(resource, kind, opts) when kind in [:consumers, :producers] do
    opts = NimbleOptions.validate!(opts, @await_options_schema)
    deadline = deadline(Keyword.fetch!(opts, :timeout))

    case resource do
      root when is_pid(root) ->
        await(root, kind, deadline, 0)

      name when is_binary(name) or is_atom(name) ->
        await({name, Keyword.fetch!(opts, :client)}, kind, deadline, 0)
    end
  end

  defp await(resource, kind, deadline, backoff) do
    case readiness(resource, kind, deadline) do
      {:error, :not_ready} -> retry(resource, kind, deadline, backoff, :timeout)
      {:error, :not_found} when is_tuple(resource) -> retry(resource, kind, deadline, backoff, :not_found)
      result -> result
    end
  end

  defp retry(resource, kind, deadline, backoff, reason) do
    case remaining(deadline) do
      0 ->
        {:error, reason}

      remaining ->
        wait = Backoff.next(backoff)
        Process.sleep(min(wait, remaining))
        await(resource, kind, deadline, wait)
    end
  end

  defp readiness({name, client}, kind, deadline) do
    with {:ok, root} <- Client.lookup(kind, name, client), do: readiness(root, kind, deadline)
  end

  defp readiness(root, expected_kind, deadline) do
    with :root <- kind(root),
         true <- matching_root_kind?(root, expected_kind),
         children = supervisor_children(root, remaining(deadline)),
         %{kind: kind, pid: controller} <- controller_child(children),
         true <- expected_kind in [nil, kind],
         {:ok, shape} <- controller_ready(controller, deadline) do
      if is_nil(expected_kind), do: :ok, else: workers_readiness(root, shape, deadline)
    else
      {:error, _reason} = error -> error
      _not_a_matching_root -> {:error, :not_found}
    end
  catch
    :exit, {:timeout, {GenServer, :call, _call}} -> {:error, :timeout}
  end

  defp matching_root_kind?(_root, nil), do: true

  defp matching_root_kind?(root, expected_kind) do
    case :proc_lib.get_label(root) do
      {Root, kind} -> kind == expected_kind
      # The controller's child ID still identifies a root started before it had a label.
      _unlabelled -> true
    end
  end

  defp workers_readiness(root, shape, deadline) do
    # Discovery can finish while we wait for its status, so take the partition snapshot afterward.
    children = supervisor_children(root, remaining(deadline))
    partitions = partitions_from(children)

    # A stream consumer can be assigned no segments at all, and is then ready with none, as long as
    # its root is still there: one that went down since its status was read has no children.
    has_assignment? = partitions != [] or (shape == :stream and children != [])

    if has_assignment? and Enum.all?(partitions, &partition_ready?(&1, deadline)) and
         router_ready?(children, deadline) do
      :ok
    else
      {:error, :not_ready}
    end
  end

  defp partition_ready?({_index, partition}, deadline) do
    partition |> partition_worker(remaining(deadline)) |> process_ready?(deadline)
  end

  # A scalable producer also waits for its router to know a worker for each active segment. Any
  # other resource has no router.
  defp router_ready?(children, deadline) do
    case router_from(children) do
      :none -> true
      router -> process_ready?(router, deadline)
    end
  end

  defp process_ready?(pid, deadline) when is_pid(pid) do
    GenServer.call(pid, :ready?, remaining(deadline))
  catch
    :exit, {_reason, {GenServer, :call, _call}} -> false
  end

  defp process_ready?(_not_running, _deadline), do: false

  @spec deadline(timeout()) :: integer() | :infinity
  def deadline(:infinity), do: :infinity
  def deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

  @spec remaining(integer() | :infinity) :: timeout()
  def remaining(:infinity), do: :infinity
  def remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp controller_ready(controller, deadline) when is_pid(controller) do
    case GenServer.call(controller, :status, remaining(deadline)) do
      :initializing -> {:error, :not_ready}
      {:ready, shape} -> {:ok, shape}
    end
  catch
    :exit, {reason, {GenServer, :call, _call}} when is_stopped(reason) ->
      {:error, :not_ready}
  end

  defp controller_ready(_not_running, _deadline), do: {:error, :not_ready}

  defp controller_child(children) do
    Enum.find_value(children, fn
      {{Controller, kind, topic}, pid, :worker, [Controller]} ->
        %{kind: kind, topic: topic, pid: pid}

      _child ->
        false
    end)
  end

  @spec topic(pid()) :: String.t() | {:error, :not_found}
  def topic(root) do
    case controller_child(supervisor_children(root)) do
      %{topic: topic} -> topic
      nil -> {:error, :not_found}
    end
  end

  @spec resource?(pid(), :consumers | :producers) :: boolean()
  def resource?(root, expected_kind) when expected_kind in [:consumers, :producers] do
    kind(root) == :root and resource_kind(root) == expected_kind
  end

  defp resource_kind(root) do
    case controller_child(supervisor_children(root)) do
      %{kind: kind} -> kind
      nil -> :unknown
    end
  end

  @doc """
  Returns the running partition workers belonging to the logical topology `root`.

  Workers belonging to companion topologies are excluded. Other pids return an empty list.
  """
  @spec workers(pid()) :: [pid()]
  def workers(root) do
    for {_index, worker} <- partitions(root), is_pid(worker), do: worker
  end

  @doc """
  Returns `{index, pid}` for each partition worker under `root`.

  A non-partitioned topology answers its worker at index zero, and a scalable one each segment's
  worker at its segment id. Workers and stale pids have no partitions and answer an empty list.

  Partition indexes come from the child ids rather than a worker's position in the list.

  A worker between lives is reported as `:restarting` or `:undefined` instead of a pid,
  which is a distinct answer from having no such partition at all.
  """
  @spec partitions(pid()) :: [{non_neg_integer(), pid() | :restarting | :undefined}]
  def partitions(root) do
    case kind(root) do
      :root ->
        root |> supervisor_children() |> partition_workers()

      _not_a_root ->
        []
    end
  end

  # Unlike partitions/1 this does not dispatch on kind/1: it assumes a topology root.
  @spec fetch_partitions(pid(), :consumers | :producers) ::
          {:ok, [{non_neg_integer(), pid() | :restarting | :undefined}]} | {:error, :not_found}
  def fetch_partitions(root, expected_kind) do
    children = supervisor_children(root)

    case controller_child(children) do
      %{kind: ^expected_kind} -> {:ok, partition_workers(children)}
      _not_a_match -> {:error, :not_found}
    end
  end

  defp partition_workers(children) do
    for {index, partition} <- partitions_from(children), do: {index, partition_worker(partition)}
  end

  @spec router(pid()) :: pid() | :restarting | :undefined | :none
  def router(root), do: root |> supervisor_children() |> router_from()

  # :none for a root without a router, rather than :undefined, which is a router that is not
  # running.
  defp router_from(children) do
    Enum.find_value(children, :none, fn
      {Pulsar.Producer.Router, router, :worker, _modules} -> router
      _child -> nil
    end)
  end

  @spec partition_worker(pid() | :restarting | :undefined) :: pid() | :restarting | :undefined
  def partition_worker(partition), do: partition_worker(partition, :infinity)

  defp partition_worker(partition, timeout) when is_pid(partition) do
    case supervisor_children(partition, timeout) do
      [{_id, worker, :worker, _modules}] -> worker
      [] -> :restarting
    end
  end

  defp partition_worker(not_running, _timeout), do: not_running

  defp partitions_from(children) do
    Enum.flat_map(children, fn
      {{:topic, :non_partitioned}, pid, :supervisor, _modules} -> [{0, pid}]
      {{:partition, index}, pid, :supervisor, _modules} -> [{index, pid}]
      {{:segment, id, _created_at}, pid, :supervisor, _modules} -> [{id, pid}]
      _child -> []
    end)
  end

  def supervisor_children(supervisor), do: supervisor_children(supervisor, :infinity)

  defp supervisor_children(supervisor, timeout) do
    GenServer.call(supervisor, :which_children, timeout)
  catch
    :exit, {reason, {GenServer, :call, _call}} when is_stopped(reason) ->
      []
  end

  @doc """
  Which level of a topology `pid` is: its stable root, a worker, or another supervisor, such as
  the one each partition's worker runs under.

  Uses `:proc_lib.initial_call/1` rather than traversal, so supervisors are never sent calls
  intended for workers.
  """
  @spec kind(pid()) :: :root | :supervisor | :worker
  def kind(pid) do
    case :proc_lib.initial_call(pid) do
      {:supervisor, Root, _args} -> :root
      {:supervisor, _module, _args} -> :supervisor
      _worker -> :worker
    end
  end

  @doc """
  Stops a resource, by taking it out of whatever supervises it.

  Removal rather than an exit, which no restart type undoes, so an exit is left to mean one
  thing only: something went wrong. The resource is gone by the time this returns, and its
  workers with it.
  """
  @spec stop(pid()) :: :ok
  def stop(root) when is_pid(root) do
    supervisor = owning_supervisor(root)

    case terminate_by_pid(supervisor, root) do
      :ok -> :ok
      {:error, :not_found} -> stop_by_id(supervisor, root)
    end
  end

  defp child_id(supervisor, pid) do
    supervisor
    |> supervisor_children()
    |> Enum.find_value(:error, fn
      {id, ^pid, _type, _modules} -> {:ok, id}
      _child -> false
    end)
  end

  defp terminate_by_id(supervisor, id) do
    Supervisor.terminate_child(supervisor, id)
  catch
    :exit, _reason -> {:error, :not_found}
  end

  # A plain supervisor finds its children by id, not by pid, and merely stopping a :permanent
  # child would have it started over.
  defp stop_by_id(nil, root), do: stop_directly(root)

  defp stop_by_id(supervisor, root) do
    with {:ok, id} <- child_id(supervisor, root),
         :ok <- terminate_by_id(supervisor, id) do
      :ok
    else
      _absent -> stop_directly(root)
    end
  end

  defp terminate_by_pid(nil, _pid), do: {:error, :not_found}

  defp terminate_by_pid(supervisor, pid) do
    DynamicSupervisor.terminate_child(supervisor, pid)
  catch
    :exit, _reason -> {:error, :not_found}
  end

  # A resource that is already gone reads as stopped.
  defp stop_directly(pid) do
    Supervisor.stop(pid)
  catch
    :exit, _reason -> :ok
  end

  def owning_supervisor(pid) do
    with {:dictionary, dictionary} <- Process.info(pid, :dictionary),
         [ancestor | _rest] <- Keyword.get(dictionary, :"$ancestors", []),
         supervisor when not is_nil(supervisor) <- whereis(ancestor),
         true <- supervisor?(supervisor) do
      supervisor
    else
      _not_a_supervisor -> nil
    end
  end

  defp whereis(name) when is_atom(name), do: Process.whereis(name)
  defp whereis(pid) when is_pid(pid), do: pid

  defp supervisor?(pid) do
    match?({:supervisor, _module, _args}, :proc_lib.initial_call(pid))
  end
end
