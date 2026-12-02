defmodule Pulsar.Topology do
  @moduledoc false

  # Everything asked of a resource from outside it. Changing one is Root's and Controller's.

  alias Pulsar.Backoff
  alias Pulsar.Client
  alias Pulsar.Consumer.Worker, as: ConsumerWorker
  alias Pulsar.Hash
  alias Pulsar.Producer.Worker, as: ProducerWorker
  alias Pulsar.Topic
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

  @doc false
  @spec await_ready(pid(), timeout()) :: :ok | {:error, :not_found | :timeout}
  def await_ready(root, timeout) when is_pid(root) do
    await(fn -> {:ok, root} end, nil, timeout, &(&1 == :not_ready))
  end

  @doc false
  @spec await_ready(pid() | String.t() | atom(), :consumers | :producers, keyword()) ::
          :ok | {:error, :not_found | :timeout}
  def await_ready(resource, kind, opts) when kind in [:consumers, :producers] do
    opts = NimbleOptions.validate!(opts, @await_options_schema)
    timeout = Keyword.fetch!(opts, :timeout)

    case resource do
      root when is_pid(root) ->
        await(fn -> {:ok, root} end, kind, timeout, &(&1 == :not_ready))

      name when is_binary(name) or is_atom(name) ->
        resolve = fn -> Client.lookup(kind, name, Keyword.fetch!(opts, :client)) end
        await(resolve, kind, timeout, &(&1 in [:not_found, :not_ready]))
    end
  end

  defp await(resolve, expected_kind, timeout, retryable?) do
    deadline = deadline(timeout)

    case Backoff.run(fn -> readiness(resolve, expected_kind, deadline) end, retryable?, timeout) do
      {:error, :not_ready} -> {:error, :timeout}
      result -> result
    end
  end

  defp readiness(resolve, expected_kind, deadline) do
    with {:ok, root} <- resolve.(),
         :root <- kind(root),
         true <- matching_root_kind?(root, expected_kind),
         children = supervisor_children(root, remaining(deadline)),
         %{kind: kind, pid: controller} <- controller_child(children),
         true <- expected_kind in [nil, kind],
         {:ok, shape} <- controller_ready(controller, deadline) do
      if is_nil(expected_kind), do: :ok, else: workers_readiness(root, kind, shape, deadline)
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

  defp workers_readiness(root, kind, shape, deadline) do
    # Discovery can finish while we wait for its status, so take the partition snapshot afterward.
    children = supervisor_children(root, remaining(deadline))
    partitions = partitions_from(children)
    worker_module = worker_module(kind)

    # A stream consumer can be assigned no segments at all, and is then ready with none, as long as
    # its root is still there: one that went down since its status was read has no children.
    has_assignment? = partitions != [] or (shape == :stream and children != [])

    if has_assignment? and Enum.all?(partitions, &partition_ready?(&1, worker_module, deadline)) and
         router_ready?(children, deadline) do
      :ok
    else
      {:error, :not_ready}
    end
  end

  defp partition_ready?({_index, partition}, worker_module, deadline) do
    worker = partition_worker(partition, remaining(deadline))
    is_pid(worker) and worker_ready?(worker_module, worker, deadline)
  end

  # A scalable producer also waits for its router to know a worker for each active segment. Any
  # other resource has no router.
  defp router_ready?(children, deadline) do
    case router_from(children) do
      router when is_pid(router) -> GenServer.call(router, :ready?, remaining(deadline))
      :none -> true
      _restarting -> false
    end
  catch
    :exit, {_reason, {GenServer, :call, _call}} -> false
  end

  defp worker_ready?(worker_module, worker, deadline) do
    worker_module.ready?(worker, remaining(deadline))
  catch
    :exit, {_reason, {GenServer, :call, _call}} -> false
  end

  defp worker_module(:consumers), do: ConsumerWorker
  defp worker_module(:producers), do: ProducerWorker

  defp deadline(:infinity), do: :infinity
  defp deadline(timeout), do: System.monotonic_time(:millisecond) + timeout

  defp remaining(:infinity), do: :infinity
  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp controller_ready(controller, deadline) when is_pid(controller) do
    case GenServer.call(controller, :status, remaining(deadline)) do
      :initializing -> {:error, :not_ready}
      {:ready, shape} -> {:ok, shape}
    end
  catch
    :exit, {reason, {GenServer, :call, _call}} when reason in [:noproc, :normal, :shutdown] ->
      {:error, :not_ready}

    :exit, {{:shutdown, _reason}, {GenServer, :call, _call}} ->
      {:error, :not_ready}
  end

  defp controller_ready(_not_running, _deadline), do: {:error, :not_ready}

  defp controller_child(children) do
    Enum.find_value(children, fn
      {{Controller, kind, topic, scheme}, pid, :worker, [Controller]} ->
        %{kind: kind, topic: topic, scheme: scheme, pid: pid}

      _child ->
        false
    end)
  end

  @doc false
  @spec topic(pid()) :: String.t() | {:error, :not_found}
  def topic(root) do
    case controller_child(supervisor_children(root)) do
      %{topic: topic} -> topic
      nil -> {:error, :not_found}
    end
  end

  @doc false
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
        for {index, partition} <- root |> supervisor_children() |> partitions_from(),
            do: {index, partition_worker(partition)}

      _not_a_root ->
        []
    end
  end

  # How a producer routes a send, from one traversal. A scalable topic's producer sends through
  # its router: see Pulsar.Producer.Router. Any other answers each partition's supervisor and the
  # configured hashing scheme, for a producer that needs both to route a keyed message. It
  # resolves only the partition it picks through partition_worker/1, so a send costs two calls
  # whatever the partition count. The controller entry that carries the scheme also says whose
  # root this is, so a consumer's is refused for free.
  #
  # Unlike partitions/1 this does not dispatch on kind/1: it assumes a topology root.
  @doc false
  @spec routing(pid()) ::
          {:partitions, [{non_neg_integer(), pid() | :restarting | :undefined}], Hash.scheme() | nil}
          | {:router, pid() | :restarting | :undefined}
          | {:error, :not_found}
  def routing(root) do
    children = supervisor_children(root)

    case controller_child(children) do
      %{kind: :producers, topic: topic, scheme: scheme} ->
        if Topic.scalable?(topic),
          do: {:router, router_from(children)},
          else: {:partitions, partitions_from(children), scheme}

      _not_a_producer ->
        {:error, :not_found}
    end
  end

  @doc false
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

  @doc false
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

  @doc false
  def supervisor_children(supervisor), do: supervisor_children(supervisor, :infinity)

  defp supervisor_children(supervisor, timeout) do
    GenServer.call(supervisor, :which_children, timeout)
  catch
    :exit, {reason, {GenServer, :call, _call}} when reason in [:noproc, :normal, :shutdown] ->
      []

    :exit, {{:shutdown, _reason}, {GenServer, :call, _call}} ->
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

  @doc false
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
