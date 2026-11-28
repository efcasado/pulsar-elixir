defmodule Pulsar.QueueConsumer do
  @moduledoc """
  A queue consumer reads a Pulsar 5 scalable topic (`topic://`) and hands each message to a
  callback module, like `Pulsar.Consumer` does for other topics.

  Each message goes to one consumer on the subscription and is acknowledged on its own. Messages
  are not delivered in order, not even for one key. A queue consumer reads every segment of the
  topic and follows the topic as the broker splits and merges them: see the
  [Scalable Topics](scalable_topics.md) guide.

  It is started, stopped and declared like a `Pulsar.Consumer`, and its callback is an ordinary
  `Pulsar.Consumer.Callback`. To declare one on a client, list it as
  `{Pulsar.QueueConsumer, opts}` among the client's `:consumers`:

      {Pulsar.Client,
       host: "pulsar://localhost:6650",
       consumers: [
         {Pulsar.QueueConsumer,
          topic: "topic://public/default/orders",
          subscription_name: "order-service",
          callback_module: MyApp.OrderHandler}
       ]}

  Start several separately named queue consumers on one subscription to spread its load.

  It takes the `Pulsar.Consumer` options except the ones it decides for itself,
  #{Enum.map_join(Pulsar.QueueConsumer.Options.decided(), ", ", fn {key, _value} -> "`#{inspect(key)}`" end)},
  and the ones it does not offer,
  #{Enum.map_join(Pulsar.QueueConsumer.Options.refused(), " and ", fn {key, _value} -> "`#{inspect(key)}`" end)}.
  Passing any of those raises an `ArgumentError` saying why.

  Queue consumers and consumers share one registry on a client, so either module's functions act
  on either kind.

  ## Options

  #{Pulsar.QueueConsumer.Options.docs()}
  """

  alias Pulsar.Consumer
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData
  alias Pulsar.QueueConsumer.Options
  alias Pulsar.Topology.Root

  @doc false
  def child_spec(opts), do: Root.child_spec(__MODULE__, id(opts), opts)

  @doc """
  Starts a queue consumer, linked to the calling process.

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
  Adds a queue consumer to a running client.

  Returns once the stable consumer root has been registered; segment discovery and worker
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
  Waits for a queue consumer and the workers of every segment in its current layout to be ready.
  See `Pulsar.Consumer.await_ready/2`.

  A segment whose topic the broker has deleted before the layout dropping it arrives has no
  worker until then, so the wait times out in that window.
  """
  @spec await_ready(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found | :timeout}
  defdelegate await_ready(consumer, opts \\ []), to: Consumer

  @doc """
  Stops a queue consumer, given its pid or its name. See `Pulsar.Consumer.stop/2`.
  """
  @spec stop(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found}
  defdelegate stop(consumer, opts \\ []), to: Consumer

  @doc """
  Acknowledges messages from a process other than the worker that delivered them. See
  `Pulsar.Consumer.ack/2`.
  """
  @spec ack(pid(), MessageIdData.t() | [MessageIdData.t()]) :: :ok | {:error, term()}
  defdelegate ack(consumer, message_ids), to: Consumer

  @doc """
  Negatively acknowledges messages. They are redelivered after `:redelivery_interval` when it is
  set; see `Pulsar.Consumer.nack/2`.
  """
  @spec nack(pid(), MessageIdData.t() | [MessageIdData.t()]) :: :ok | {:error, term()}
  defdelegate nack(consumer, message_ids), to: Consumer

  @doc """
  Grants flow permits to a segment's worker, or to every worker behind a queue consumer. See
  `Pulsar.Consumer.send_flow/3`.

  A segment whose topic the broker has deleted before the layout dropping it arrives has no worker
  until then, and reads as unavailable.
  """
  @spec send_flow(pid() | String.t() | atom(), pos_integer(), keyword()) :: :ok | {:error, term()}
  defdelegate send_flow(consumer, permits, opts \\ []), to: Consumer

  @doc """
  The topic a queue consumer was configured with, given its root, or the `segment://` topic a
  segment's worker consumes, given the worker. See `Pulsar.Consumer.topic/1`.
  """
  @spec topic(pid()) :: String.t() | {:error, :not_found}
  defdelegate topic(consumer), to: Consumer

  @doc false
  defdelegate id(opts), to: Consumer
end
