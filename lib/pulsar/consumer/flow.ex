defmodule Pulsar.Consumer.Flow do
  @moduledoc false

  # Flow permits of a consumer worker: how many more messages the broker may send it, or below
  # zero how many a batch overdrew, and when to grant more. A worker keeps them in its
  # :flow_policy, :flow_threshold, :flow_refill and :flow_outstanding_permits fields, and grants
  # them to its :consumer_id on its :broker_pid.

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  require Logger

  @max_permits 2_147_483_647

  @type worker :: Pulsar.Consumer.Worker.t() | Pulsar.Consumer.StreamWorker.t()

  @doc """
  Whether `permits` is a grant the broker accepts: it reads a flow command's count as a signed
  32-bit integer and refuses any that is not positive.
  """
  defguard is_grant(permits) when permits in 1..@max_permits

  @doc """
  Lets the broker send `permits` more messages.
  """
  @spec grant(worker(), pos_integer()) :: {:ok, worker()} | {:error, term()}
  def grant(worker, permits) do
    case send_flow_command(worker, permits) do
      :ok -> {:ok, %{worker | flow_outstanding_permits: worker.flow_outstanding_permits + permits}}
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Counts permits a delivery spent. The broker sends whole entries while it holds any permits, so
  a batch can overdraw them, taking the count below zero as it does the broker's.
  """
  @spec consume(worker(), non_neg_integer()) :: worker()
  def consume(worker, count) do
    %{worker | flow_outstanding_permits: worker.flow_outstanding_permits - count}
  end

  @doc """
  Grants what the worker's flow policy asks for once a delivery has spent `consumed` permits.
  Exits if the grant cannot be sent.
  """
  @spec refill(worker(), non_neg_integer()) :: worker()
  def refill(worker, 0), do: worker

  def refill(worker, consumed) do
    case decide(worker, consumed) do
      :ok ->
        worker

      {:grant, permits} when is_grant(permits) ->
        case grant(worker, permits) do
          {:ok, worker} -> worker
          {:error, reason} -> exit({:send_flow_failed, reason})
        end

      unexpected_result ->
        Logger.warning("Unexpected flow policy result: #{inspect(unexpected_result)}, granting no permits")
        worker
    end
  end

  defp decide(%{flow_policy: :auto} = worker, _consumed) do
    if worker.flow_outstanding_permits <= worker.flow_threshold and worker.flow_refill > 0 do
      {:grant, min(worker.flow_refill - min(worker.flow_outstanding_permits, 0), @max_permits)}
    else
      :ok
    end
  end

  defp decide(%{flow_policy: {module, function, args}} = worker, consumed) do
    flow = %{consumed: consumed, outstanding: worker.flow_outstanding_permits}

    apply(module, function, [flow | args])
  end

  defp send_flow_command(worker, permits) do
    flow_command = %Binary.CommandFlow{
      consumer_id: worker.consumer_id,
      messagePermits: permits
    }

    outstanding_permits = worker.flow_outstanding_permits

    start_metadata = %{
      consumer_id: worker.consumer_id,
      permits_requested: permits,
      permits_before: outstanding_permits
    }

    :telemetry.span(
      [:pulsar, :consumer, :flow_control],
      start_metadata,
      fn ->
        result = Pulsar.Broker.send_command(worker.broker_pid, flow_command)

        stop_metadata = %{success: true, permits_after: outstanding_permits + permits}

        {result, Map.merge(start_metadata, stop_metadata)}
      end
    )
  end
end
