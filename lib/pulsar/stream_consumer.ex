defmodule Pulsar.StreamConsumer do
  @moduledoc """
  Consumes a Pulsar 5 scalable topic (`topic://`) in key order using
  a standard `Pulsar.Consumer.Callback` for each assigned segment.

  Separately named stream consumers can use the same subscription.
  The broker assigns segments and can share a segment by key buckets.
  A stream consumer can be ready with an empty assignment.

  Callback acknowledgements and `ack/2` are cumulative within the worker that
  delivered the message. Each segment runs its own callback and advances its
  own cursor. See the [Scalable Topics](scalable_topics.md) guide.

  Declare a stream consumer as `{Pulsar.StreamConsumer, opts}` among a client's
  `:consumers`, or start it at runtime with `start/1`.

  ## Options

  #{Pulsar.StreamConsumer.Options.docs()}
  """

  alias Pulsar.Consumer
  alias Pulsar.StreamConsumer.Options
  alias Pulsar.Topology.Root

  @doc false
  def child_spec(opts), do: Root.child_spec(__MODULE__, id(opts), opts)

  @doc """
  Starts a stream consumer, linked to the calling process.

  Returns the stable consumer root. See the module documentation for the options.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    opts
    |> Options.validate!()
    |> Options.to_consumer_options()
    |> Consumer.start_root()
  end

  @doc """
  Adds a stream consumer to a running client.

  Returns once the stable consumer root has been registered; assignment and worker
  initialization continue asynchronously. See `Pulsar.Consumer.start/1`.
  """
  @spec start(keyword()) :: DynamicSupervisor.on_start_child()
  def start(opts) when is_list(opts), do: opts |> Options.validate!() |> Consumer.start_under_client(__MODULE__)

  @doc """
  Same as `start/1`, with the three required options given positionally.
  """
  @spec start(String.t(), String.t(), module(), keyword()) :: DynamicSupervisor.on_start_child()
  def start(topic, subscription_name, callback_module, opts \\ []) do
    start(Keyword.merge(opts, topic: topic, subscription_name: subscription_name, callback_module: callback_module))
  end

  @doc """
  Waits for a stream consumer and the workers of its assigned segments to be ready.
  See `Pulsar.Consumer.await_ready/2`.

  An empty assignment is ready once the broker confirms it and any previous workers finish
  draining. While a revoked worker drains, this call waits even if other workers can deliver.
  """
  @spec await_ready(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found | :timeout}
  defdelegate await_ready(consumer, opts \\ []), to: Consumer

  @doc """
  Stops a stream consumer, given its pid or its name. See `Pulsar.Consumer.stop/2`.
  """
  @spec stop(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found}
  defdelegate stop(consumer, opts \\ []), to: Consumer

  @doc """
  Cumulatively acknowledges messages on the worker that delivered them. Pass that worker's pid
  when acknowledging from outside the callback. Returns `{:error, :not_found}` if the worker has
  already stopped. See `Pulsar.Consumer.ack/2`.
  """
  @spec ack(pid(), struct() | [struct()]) :: :ok | {:error, term()}
  def ack(consumer, message_ids) when is_pid(consumer) do
    with_delivery_worker(fn -> Consumer.ack(consumer, message_ids) end)
  end

  @doc """
  Negatively acknowledges a deferred delivery on the worker that delivered it. If any of the
  given messages are still pending, the worker stops so the broker can replay outstanding
  deliveries when the segment reattaches. Returns `{:error, :not_found}` if the worker has stopped.
  """
  @spec nack(pid(), struct() | [struct()]) :: :ok | {:error, term()}
  def nack(consumer, message_ids) when is_pid(consumer) do
    with_delivery_worker(fn -> Consumer.nack(consumer, message_ids) end)
  end

  defp with_delivery_worker(fun) do
    fun.()
  catch
    :exit, {{exception, stacktrace}, {GenServer, :call, _call}} = reason
    when is_exception(exception) and is_list(stacktrace) ->
      exit(reason)

    :exit, {reason, {GenServer, :call, _call}} when reason not in [:timeout, :calling_self] ->
      {:error, :not_found}
  end

  @doc """
  Grants flow permits to a segment's worker, or to every worker behind a stream consumer. See
  `Pulsar.Consumer.send_flow/3`.
  """
  @spec send_flow(pid() | String.t() | atom(), pos_integer(), keyword()) :: :ok | {:error, term()}
  defdelegate send_flow(consumer, permits, opts \\ []), to: Consumer

  @doc """
  The topic a stream consumer was configured with, given its root, or the `segment://` topic a
  segment's worker consumes, given the worker. See `Pulsar.Consumer.topic/1`.
  """
  @spec topic(pid()) :: String.t() | {:error, :not_found}
  defdelegate topic(consumer), to: Consumer

  @doc false
  defdelegate id(opts), to: Consumer
end
