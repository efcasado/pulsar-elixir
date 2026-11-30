defmodule Pulsar.Topology.Controller.Partitions do
  @moduledoc false

  # A partitioned or non-partitioned topic, discovered by polling its partition metadata. The
  # tree grows with the topic's partitions and never shrinks.

  @behaviour Pulsar.Topology.Controller.Protocol

  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Resolver
  alias Pulsar.Topology.Root

  require Logger

  @impl true
  def init(state, opts, controller_opts) do
    partitions = %{
      resolver: Keyword.get(controller_opts, :resolver, &Resolver.partition_count/2),
      interval: Keyword.fetch!(opts, :partition_discovery_interval_ms),
      desired: nil
    }

    Map.put(state, :partitions, partitions)
  end

  @impl true
  def discover(state) do
    Logger.debug("Discovering topology metadata for #{state.topic}")

    case resolve_metadata(state) do
      {:ok, desired} ->
        Logger.debug("Topology metadata for #{state.topic} reports #{desired} partitions")

        case reconcile(state, desired) do
          {:ok, outcome} -> ready(state, outcome)
          {:error, reason} -> Controller.fail_discovery(state, :reconciliation, reason)
        end

      {:error, reason} ->
        Controller.retry_or_fail(state, :metadata, reason)
    end
  end

  defp resolve_metadata(state) do
    Controller.span(:discovery, state, %{}, fn -> do_resolve_metadata(state) end)
  end

  defp do_resolve_metadata(state) do
    case state.partitions.resolver.(state.topic, client: state.client) do
      {:ok, desired} when is_integer(desired) and desired >= 0 ->
        {:ok, desired}

      {:ok, invalid} ->
        {:error, {:invalid_partition_count, invalid}}

      {:error, _reason} = error ->
        error
    end
  catch
    kind, reason -> {:error, {:resolver_failed, kind, reason}}
  end

  defp reconcile(state, desired) do
    Logger.debug("Reconciling topology for #{state.topic}: desired_partitions=#{desired}")

    case Controller.span(:reconciliation, state, %{desired_partition_count: desired}, fn ->
           reconcile_topology(state, desired)
         end) do
      {:ok, outcome} = result ->
        summary = "partitions=#{outcome.partition_count}, added_partitions=#{inspect(outcome.added_partitions)}"
        Controller.log_reconciliation(state, outcome.added_partitions != [], summary)
        result

      {:error, _reason} = error ->
        error
    end
  end

  defp reconcile_topology(state, desired) do
    case Root.reconcile(state.topology, desired, state.config) do
      {:ok, outcome} ->
        {:ok, Map.put(outcome, :desired_partition_count, desired)}

      {:error, _reason} = error ->
        error
    end
  end

  defp ready(state, outcome) do
    state = %{
      state
      | status: status(outcome.partition_count),
        partitions: %{state.partitions | desired: outcome.partition_count},
        discovery_backoff: 0
    }

    {:noreply, schedule_discovery(state)}
  end

  defp schedule_discovery(%{partitions: %{desired: 0}} = state), do: state
  defp schedule_discovery(%{partitions: %{interval: false}} = state), do: state

  defp schedule_discovery(state) do
    Process.send_after(self(), :discover, state.partitions.interval)
    state
  end

  defp status(0), do: {:ready, :non_partitioned}
  defp status(partitions), do: {:ready, {:partitioned, partitions}}
end
