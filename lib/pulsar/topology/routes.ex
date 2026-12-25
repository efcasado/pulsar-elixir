defmodule Pulsar.Topology.Routes do
  @moduledoc false

  # Where a producer's sends go, in a table that its root owns, so that a send calls no supervisor:
  # the worker of each partition or, for a scalable producer, its router.
  #
  # Each enters itself as it starts, and so replaces the one it was started for. The controller
  # enters the partition count once every partition is in the tree. The table is found through the
  # root's process dictionary, as a producer can be sent to by pid and need not be registered.

  alias Pulsar.Hash

  @spec new() :: :ets.table()
  def new do
    routes = :ets.new(__MODULE__, [:public, read_concurrency: true])
    Process.put(__MODULE__, routes)
    routes
  end

  # Consumers have no routes.
  @spec enter(:ets.table() | nil, :router | non_neg_integer()) :: :ok
  def enter(nil, _key), do: :ok
  def enter(routes, key), do: insert(routes, {key, self()})

  @spec put_partitions(:ets.table() | nil, pos_integer(), Hash.scheme() | nil) :: :ok
  def put_partitions(nil, _count, _hashing_scheme), do: :ok
  def put_partitions(routes, count, hashing_scheme), do: insert(routes, {:partitions, count, hashing_scheme})

  defp insert(routes, row) do
    :ets.insert(routes, row)
    :ok
  end

  @spec find(pid(), binary() | nil) :: {:ok, pid() | {:router, pid()}} | {:error, term()}
  def find(root, partition_key) when node(root) == node() do
    case Process.info(root, {:dictionary, __MODULE__}) do
      {_key, routes} when routes != :undefined -> route(routes, partition_key)
      _no_routes -> {:error, :not_found}
    end
  end

  def find(root, partition_key) do
    with {:badrpc, reason} <- :rpc.call(node(root), __MODULE__, :find, [root, partition_key]),
         do: {:error, {:producer_died, reason}}
  end

  defp route(routes, partition_key) do
    case lookup(routes, :router) do
      {:router, router} -> with {:ok, router} <- running(router), do: {:ok, {:router, router}}
      nil -> route_partition(routes, partition_key)
      :gone -> {:error, :not_found}
    end
  end

  defp route_partition(routes, partition_key) do
    with {:partitions, count, hashing_scheme} <- lookup(routes, :partitions),
         {_index, worker} <- lookup(routes, select(partition_key, hashing_scheme, count)) do
      running(worker)
    else
      nil -> {:error, :not_ready}
      :gone -> {:error, :not_found}
    end
  end

  # The table goes with its root, which can stop at any time.
  defp lookup(routes, key) do
    routes |> :ets.lookup(key) |> List.first()
  rescue
    ArgumentError -> :gone
  end

  defp select(nil, _hashing_scheme, count), do: :rand.uniform(count) - 1
  defp select(partition_key, hashing_scheme, count), do: Hash.partition(hashing_scheme, partition_key, count)

  # One that has gone stays in the table until its replacement starts.
  defp running(pid), do: if(Process.alive?(pid), do: {:ok, pid}, else: {:error, :not_ready})
end
