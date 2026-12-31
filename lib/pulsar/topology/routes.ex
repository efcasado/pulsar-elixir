defmodule Pulsar.Topology.Routes do
  @moduledoc false

  # Where a producer's sends go, in a table that its root owns, so that a send calls no supervisor:
  # the worker of each partition or, for a scalable producer, its router.
  #
  # The controller enters the partition count once every partition is in the tree. The table is
  # registered beside the root's pid, for a send by name. A send by pid reads it from the root's process
  # dictionary, which waits for the root to be scheduled.

  alias Pulsar.Hash

  @spec new({:via, Registry, {atom(), term()}} | nil) :: :ets.table()
  def new(registration) do
    routes = :ets.new(__MODULE__, [:public, read_concurrency: true])
    Process.put(__MODULE__, routes)
    register(registration, routes)
    routes
  end

  defp register(nil, _routes), do: :ok

  defp register({:via, Registry, {registry, name}}, routes) do
    {^routes, nil} = Registry.update_value(registry, name, fn nil -> routes end)
    :ok
  end

  # Tells a consumer from a producer whose root has yet to start its table.
  @spec none() :: :ok
  def none do
    Process.put(__MODULE__, :none)
    :ok
  end

  @doc """
  A child specification that records the router or partition worker whenever it starts.

  Its supervisor makes the entry, so one that was killed cannot replace what its successor entered.
  """
  @spec child_spec({module(), keyword()}, :ets.table(), :router | non_neg_integer()) :: Supervisor.child_spec()
  def child_spec({module, opts} = child, routes, key) do
    Supervisor.child_spec(child, start: {__MODULE__, :start_link, [module, opts, routes, key]})
  end

  def start_link(module, opts, routes, key) do
    with {:ok, pid} <- module.start_link(opts) do
      batches? = Keyword.get(opts, :batch_enabled, false)

      case key do
        :router -> :ets.insert(routes, {:route, {{:router, pid}, batches?}})
        index -> :ets.insert(routes, {index, {pid, batches?}})
      end

      {:ok, pid}
    end
  end

  # Never lowered, as partitions are never removed.
  @spec put_partitions(:ets.table(), pos_integer(), Hash.scheme() | nil) :: :ok
  def put_partitions(routes, count, hashing_scheme) do
    case :ets.lookup(routes, :route) do
      [{:route, {:partitions, current, _hashing_scheme}}] when current >= count -> :ok
      _fewer -> :ets.insert(routes, {:route, {:partitions, count, hashing_scheme}})
    end

    :ok
  end

  @typedoc "The worker or router that takes a send, and whether it batches."
  @type target :: {pid() | {:router, pid()}, boolean()}

  @doc """
  Finds the worker or router that takes a send to `producer`. It is not checked to be running, as
  that would wait for a busy one. Returns `:error` for a process that is not a started root: a
  worker, a supervisor, or a root still starting.
  """
  @spec find(pid(), binary() | nil) ::
          {:ok, target()} | {:error, :not_ready | :not_found | {:producer_died, :noproc}} | :error
  def find(producer, partition_key) do
    case Process.info(producer, {:dictionary, __MODULE__}) do
      {_key, :undefined} -> :error
      {_key, :none} -> {:error, :not_found}
      {_key, routes} -> route(routes, partition_key)
      nil -> {:error, {:producer_died, :noproc}}
    end
  end

  @doc "As `find/2`, given the producer's routes."
  @spec route(:ets.table(), binary() | nil) :: {:ok, target()} | {:error, :not_ready | :not_found}
  def route(routes, partition_key) do
    with {:ok, {:partitions, count, hashing_scheme}} <- lookup(routes, :route) do
      lookup(routes, select(partition_key, hashing_scheme, count))
    end
  end

  # The table goes with its root, which can stop at any time.
  defp lookup(routes, key) do
    case :ets.lookup(routes, key) do
      [{_key, value}] -> {:ok, value}
      [] -> {:error, :not_ready}
    end
  rescue
    ArgumentError -> {:error, :not_found}
  end

  defp select(nil, _hashing_scheme, 1), do: 0
  defp select(nil, _hashing_scheme, count), do: :rand.uniform(count) - 1
  defp select(partition_key, hashing_scheme, count), do: Hash.partition(hashing_scheme, partition_key, count)
end
