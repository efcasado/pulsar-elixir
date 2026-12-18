defmodule Pulsar.Consumer do
  @moduledoc """
  A consumer subscribes to a topic and hands each message to a callback module.

  This module is how you add, inspect and stop consumers. To declare them on a client
  instead, so they start and restart with it, see `Pulsar.Client`. The callback module
  they dispatch into is `Pulsar.Consumer.Callback`.

  `start/1` adds a consumer to a running client and `stop/2` removes it. Operations target
  the logical consumer by its stable root or registered name without exposing its partition
  workers. `await_ready/2` waits for its topology and configured workers when an operation
  must not observe asynchronous startup.

  `ack/2` and `nack/2` acknowledge manually, from a process other than the worker that
  delivered the message. `send_flow/3` grants permits to a worker or every worker behind
  the consumer root. See the [acknowledgement and redelivery guide](acknowledgements.html) for
  callback outcomes, manual acknowledgement, ACK scope, and retries.

  ## Consumer types

  `:consumer_type` says how a consumer subscribes.

  - `:classic`, the default, subscribes to each partition of a `persistent://` or
    `non-persistent://` topic, or to a non-partitioned one, and shares the subscription as
    `:subscription_type` says.
  - `:queue` consumes a Pulsar 5 scalable topic (`topic://`), or a regular `persistent://`
    topic through the scalable path, as a queue. Each message goes to
    one consumer on the subscription and is acknowledged on its own. Messages are not delivered
    in order, not even for one key. A queue consumer reads every segment of the topic and
    follows the topic as the broker splits and merges them. Start several separately named
    queue consumers on one subscription to spread its load. A queue consumer of a regular
    `persistent://` topic keeps running when the topic is migrated to a scalable one: see
    [Migrating Regular Topics](scalable_topics.md#migrating-regular-topics).
  - `:stream` consumes a scalable topic in key order. Separately named stream consumers can use
    the same subscription: the broker assigns segments to them and can share a segment by key
    buckets, and a stream consumer can be ready with an empty assignment. Each segment runs its
    own callback and advances its own cursor. Acknowledgements are cumulative within the worker
    that delivered the message, except on a segment shared by key buckets, where the worker
    acknowledges each message it received. Once a regular topic is migrated, a stream consumer
    consumes it by its `topic://` name: see
    [After the Migration](scalable_topics.md#after-the-migration).

  A queue or stream consumer runs one worker per segment, and its callback is an ordinary
  `Pulsar.Consumer.Callback`. It decides some options for itself and does not offer others.
  Passing any of them raises an `ArgumentError` saying why:

  #{Pulsar.Consumer.Options.type_docs()}

  To declare one on a client, list it among the client's `:consumers` like any consumer:

      {Pulsar.Client,
       host: "pulsar://localhost:6650",
       consumers: [
         [
           topic: "topic://public/default/orders",
           consumer_type: :queue,
           subscription_name: "order-service",
           callback_module: MyApp.OrderHandler
         ]
       ]}

  See the [Scalable Topics](scalable_topics.md) guide.

  ## Flow Control

  A consumer grants `:flow_initial` permits when it subscribes, and `:flow_policy` refills
  them from there. `:auto` grants `:flow_refill`, plus any permits a batch overdrew, up to
  2,147,483,647 in all, whenever outstanding permits reach `:flow_threshold`. Name a `{module, function, args}` to decide for
  yourself:

      defmodule MyApp.Flow do
        def decide(%{outstanding: outstanding}, refill) when outstanding <= 20,
          do: {:grant, refill - min(outstanding, 0)}

        def decide(_flow, _refill), do: :ok
      end

      Pulsar.Consumer.start(topic, subscription, MyApp.Callback,
        flow_policy: {MyApp.Flow, :decide, [100]}
      )

  It is asked after every delivery with `%{consumed: permits, outstanding: permits}`, and
  answers `:ok` or `{:grant, permits}`. `:consumed` is what the delivery cost and
  `:outstanding` what is left after it, before any grant the policy makes. Any other answer,
  including a grant of more than 2,147,483,647 permits, is logged and grants nothing.

  A batch can cost more permits than were left: the broker sends whole entries while it holds
  any permits. `:outstanding` is then below zero by what the batch overdrew, and the broker sends
  nothing more until grants bring it back above zero. A policy that grants a fixed refill can
  leave it at zero or below and stall the consumer, so the example adds the deficit.

  `:consumed` counts every message the broker charged for, not the ones a callback saw. The
  broker also charges for batch members compacted away and deliveries diverted to a dead letter
  topic, neither of which reach `c:Pulsar.Consumer.Callback.handle_message/2` or
  `c:Pulsar.Consumer.Callback.handle_invalid_message/2`, though a partly acknowledged entry
  that comes back costs only the members still unacknowledged. A policy counting callbacks
  instead eventually believes the broker holds permits it has already spent.

  Two things follow from a policy only being asked after a delivery. It cannot grant the
  first permits, since without them nothing is delivered: those come from `:flow_initial`, or
  from `send_flow/3` in another process. And it runs in the consumer process, so it must not
  call `send_flow/3` on that consumer — that is a call to itself and deadlocks. Handing the
  decision to another process, which then calls `send_flow/3`, is fine as long as that process
  is not waiting on this one.

  A policy that always answers `:ok` grants nothing, leaving every refill to `send_flow/3`.
  Granting does not ask the policy again, and neither does `send_flow/3`.

  ## Options

  #{Pulsar.Consumer.Options.docs()}
  """

  alias Pulsar.Client
  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Consumer.Flow
  alias Pulsar.Consumer.Options
  alias Pulsar.Consumer.StreamWorker
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData
  alias Pulsar.Topology
  alias Pulsar.Topology.Root

  require Flow

  @doc false
  def child_spec(opts), do: Root.child_spec(__MODULE__, id(opts), opts)

  @doc """
  Starts a consumer, linked to the calling process.

  Returns the stable consumer root. See the module documentation for the options.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    opts = Options.validate!(opts)
    topic = Keyword.fetch!(opts, :topic)
    client = Keyword.fetch!(opts, :client)

    opts =
      opts
      |> Options.to_worker_options()
      |> Keyword.put_new_lazy(:name, fn ->
        default_name(topic, Keyword.fetch!(opts, :subscription_name))
      end)
      |> Keyword.put(:companions, &DeadLetter.attach/1)

    registration = {:via, Registry, {Client.registry(:consumers, client), Keyword.fetch!(opts, :name)}}
    Root.start_link(worker(Keyword.fetch!(opts, :consumer_type)), [name: registration], :consumers, opts)
  end

  defp worker(:stream), do: StreamWorker
  defp worker(_type), do: Worker

  @doc """
  Adds a consumer to a running client.

  For consumers whose set is only known at runtime. Prefer the client's `:consumers` for
  ones known up front: a consumer added here is not recreated if the client restarts.

  Returns once the stable consumer supervisor has been registered. Topic discovery and
  worker initialization continue asynchronously; worker-dependent operations return
  `{:error, :not_ready}` until discovery completes.
  """
  @spec start(keyword()) :: DynamicSupervisor.on_start_child()
  def start(opts) when is_list(opts) do
    opts = Options.validate!(opts)
    Client.start_resource(Client.resource_supervisor(:consumers, Keyword.fetch!(opts, :client)), {__MODULE__, opts})
  end

  @doc """
  Same as `start/1`, with the three required options given positionally.
  """
  @spec start(String.t(), String.t(), module(), keyword()) :: DynamicSupervisor.on_start_child()
  def start(topic, subscription_name, callback_module, opts \\ []) do
    start(
      Keyword.merge(opts,
        topic: topic,
        subscription_name: subscription_name,
        callback_module: callback_module
      )
    )
  end

  @doc """
  Waits for a consumer and all its configured workers to be ready.

  Takes the stable root returned by `start/1` or its registered name. A named consumer is
  resolved repeatedly, so the wait also tolerates its client or resource branch restarting.
  A root that belongs to a producer returns `{:error, :not_found}` without waiting.

  Readiness means initial topic discovery and topology construction have completed, and every
  configured worker has subscribed and initialized its callback. A worker that repeatedly
  fails initialization causes the wait to time out. Readiness is a snapshot: it does not
  guarantee continued broker availability or prevent a worker from restarting immediately
  afterward.

  A queue consumer waits for the workers of every segment in its current layout. A segment
  whose topic the broker has deleted before the layout dropping it arrives has no worker until
  then, so the wait times out in that window. A stream consumer waits for the workers of its
  assigned segments. An empty assignment is ready once the broker confirms it and any previous
  workers finish draining, and while a revoked worker drains, the wait goes on even if other
  workers can deliver.

  Options:

  - `:timeout` - maximum time to wait in milliseconds, or `:infinity`; defaults to 5 seconds
  - `:client` - client name or pid used to resolve a consumer name; defaults to `:default`
  """
  @spec await_ready(pid() | String.t() | atom(), keyword()) ::
          :ok | {:error, :not_found | :timeout}
  def await_ready(consumer, opts \\ []), do: Topology.await_ready(consumer, :consumers, opts)

  @doc """
  Stops a consumer, given its pid or its name.

  A pid must be the stable root returned by `start/1` or `start_link/1`. Worker pids used for
  acknowledgement are not consumer roots and return `{:error, :not_found}` here.

  A root started as a static child is `:permanent`, but stopping it goes through its supervisor
  rather than exiting it, so it stays stopped; its child spec remains in that tree as
  `:undefined` until the supervisor restarts. A consumer declared on a client is not a static
  child: stopping it removes it until the client restarts.

  `:client` selects which client to resolve a name through, and is not needed for a pid: the
  supervisor that owns a root is read from the root itself.
  """
  @spec stop(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found}
  def stop(consumer, opts \\ [])

  def stop(consumer, _opts) when is_pid(consumer) do
    if Topology.resource?(consumer, :consumers) do
      Topology.stop(consumer)
    else
      {:error, :not_found}
    end
  end

  def stop(name, opts) when is_binary(name) or is_atom(name) do
    case Client.lookup(:consumers, name, Keyword.get(opts, :client, :default)) do
      {:ok, consumer} -> stop(consumer, opts)
      {:error, :not_found} = error -> error
    end
  end

  @doc """
  Acknowledges one or more messages, marking them as processed.

  Takes the pid of the worker that delivered them, not a root or a name: an acknowledgement
  carries the consumer id of the worker the broker sent the message to, so no other worker
  can answer for it.

  Manual acknowledgement is for handing a message to whatever actually processes it and
  acknowledging once that work is done. Return `{:noreply, state}` from
  `c:Pulsar.Consumer.Callback.handle_message/2` to leave the message unacknowledged, passing
  along the worker and the message id:

      def handle_message(message, state) do
        MyApp.Jobs.enqueue(message.payload, ack: {self(), message.message_id})
        {:noreply, state}
      end

  The job calls `Pulsar.Consumer.ack(consumer, message_id)` when it finishes. It has to be
  that process and not the callback: every callback function runs inside its worker, so
  `ack(self(), ...)` is a `GenServer` call a process makes to itself, which exits with
  `:calling_self` and takes the consumer down.

  `:ok` means the worker accepted the IDs. Classic and queue workers buffer ACKs until
  they reach `:ack_buffer_size` or handle the `:ack_flush_interval_ms` timer. A producer
  batch counts as one entry. The worker combines all IDs in the call before checking
  the threshold. Set `ack_buffer_size: 1` to flush each call immediately. A large list
  can span several frames if it exceeds the entry or byte limit per frame.

  Pass the original message IDs from the delivery. If any ID is malformed, the call returns
  `{:error, :invalid_message_id}` before submitting any of the IDs to the worker. This check
  cannot tell whether an otherwise valid ID belongs to this worker.

  Returns `{:error, :noproc}` if the delivery worker has already exited. If the call
  times out or the worker exits before replying, returns `{:error, reason}`.

  ## Batched messages

  The broker acknowledges entries, not the messages inside them, so acking a batched message
  only counts it off: its entry is acknowledged once every message in it has been acked. The
  call is unchanged, but a message left unacked holds the ones batched with it, and a nack
  brings the whole entry back — including messages already acked from it.

  `:batch_index_ack_enabled` narrows that to just the unacked messages, on brokers configured
  for it.

  Every message must be acked eventually, or nacked with a `:redelivery_interval` configured to
  bring it back. One that is neither holds its entry's bookkeeping for the life of the consumer.

  ## Cumulative acknowledgement

  `ack_type: :cumulative` acknowledges everything up to and including the message instead,
  moving the subscription cursor through it. When one call names several messages, only the
  furthest target is sent. Nothing is counted off, and a message left unacked is acknowledged
  by the next ack that passes it.

  A cumulative ack can stop part-way through a batch when `:batch_index_ack_enabled` is true:
  its ack set covers the prefix through the target and retains the suffix for redelivery. With
  the flag off, the cursor moves only to the previous entry and the batch is redelivered whole.
  [Batching](batching.html#narrowing-redelivery-with-batch_index_ack_enabled) covers batches
  whose index set could exceed the broker's size limit.

  It is only available on `:exclusive` and `:failover` subscriptions. A stream consumer
  acknowledges this way within the worker that delivered the message, unless it shares the
  segment by key buckets: see the [Scalable Topics](scalable_topics.md) guide. See the
  `:ack_type` option for what it covers. The [acknowledgement and redelivery guide](acknowledgements.html)
  puts automatic and manual ACKs, NACKs, cumulative scope, batches, and retries together.
  """
  @spec ack(pid(), MessageIdData.t() | [MessageIdData.t()]) :: :ok | {:error, term()}
  def ack(consumer, message_ids) when is_pid(consumer) do
    acknowledge(consumer, :ack, message_ids)
  end

  @doc """
  Negatively acknowledges one or more messages, asking the broker to redeliver them.

  Takes the pid of the worker that delivered them, with the same error results as `ack/2`.
  A malformed ID rejects the entire list with `{:error, :invalid_message_id}`.

  Redelivered messages that exceed `:max_redelivery` go to the dead letter topic when
  `:dead_letter_policy` is configured, whether they were acknowledged manually or not.

  A stream consumer has no `:redelivery_interval`. If any of the given messages are still
  pending, its worker stops so the broker can replay outstanding deliveries when the segment
  reattaches.
  """
  @spec nack(pid(), MessageIdData.t() | [MessageIdData.t()]) :: :ok | {:error, term()}
  def nack(consumer, message_ids) when is_pid(consumer) do
    acknowledge(consumer, :nack, message_ids)
  end

  defp acknowledge(consumer, operation, ids) do
    ids = if is_list(ids), do: ids, else: [ids]

    if Ack.valid_message_ids?(ids) do
      GenServer.call(consumer, {operation, ids})
    else
      {:error, :invalid_message_id}
    end
  catch
    :exit, {reason, {GenServer, :call, _call}} when consumer != self() -> {:error, reason}
  end

  @doc """
  Grants a consumer more flow permits.

  Needed when the consumer's `:flow_policy` leaves refills to you, and to grant the first
  permits when `:flow_initial` is `0`, which no policy can do itself. One grant is at most
  2,147,483,647 permits, the most the broker accepts. A batch can leave a consumer owing permits;
  see [Flow Control](#module-flow-control). Permits granted here go towards that first.

  Takes the stable consumer root, one of its worker pids, or its name. Every live worker behind
  a root is granted the permits, and the first refusal is returned — retrying by name is safe,
  since a worker that already holds permits is only over-credited, and a worker that refused
  has usually been replaced by one with a different pid. If a configured partition has no live
  worker, the other partitions are granted permits before `{:error, :no_consumers_available}`
  is returned. A queue consumer's segment whose topic the broker has deleted before the layout
  dropping it arrives has no worker until then, and reads as unavailable.

  A root that belongs to a producer returns `{:error, :not_found}`.

  A consumer with no workers is an error rather than a silent success: nothing was granted,
  so nothing will be delivered. Permits belong to individual worker instances, and each grants
  `:flow_initial` for itself on subscribe, so a replacement needs another grant only for
  whatever it had been given on top of that.
  """
  @spec send_flow(pid() | String.t() | atom(), pos_integer(), keyword()) :: :ok | {:error, term()}
  def send_flow(consumer, permits, opts \\ [])

  def send_flow(consumer, permits, _opts) when is_pid(consumer) and Flow.is_grant(permits) do
    case Topology.kind(consumer) do
      :worker ->
        grant(consumer, permits)

      :supervisor ->
        {:error, :not_found}

      :root ->
        case topology_workers(consumer) do
          :initializing -> {:error, :not_ready}
          {:ready, workers, unavailable?} -> grant_all(workers, permits, unavailable?)
          {:error, :not_found} = error -> error
        end
    end
  catch
    :exit, reason -> {:error, reason}
  end

  def send_flow(name, permits, opts) when (is_binary(name) or is_atom(name)) and Flow.is_grant(permits) do
    case Client.lookup(:consumers, name, Keyword.get(opts, :client, :default)) do
      {:ok, consumer} -> send_flow(consumer, permits, opts)
      {:error, :not_found} = error -> error
    end
  end

  defp grant_all([], _permits), do: {:error, :no_consumers_available}

  defp grant_all(workers, permits) do
    workers
    |> Enum.map(&grant(&1, permits))
    |> Enum.find(:ok, &(&1 != :ok))
  end

  defp grant_all(workers, permits, unavailable?) do
    case grant_all(workers, permits) do
      :ok when unavailable? -> {:error, :no_consumers_available}
      result -> result
    end
  end

  # A worker listed a moment ago can be gone by the time it is called, which exits rather than
  # answering; that is a failure to report, not one to propagate.
  defp grant(worker, permits) do
    Worker.send_flow(worker, permits)
  catch
    :exit, reason -> {:error, reason}
  end

  @doc """
  Returns the topic a consumer is subscribed to.

  A stable root returns the topic it was configured with. This remains the exact topic for a
  consumer started on a concrete partition such as `topic-partition-3`; a root that discovered
  a partitioned base topic returns that base topic.

  A worker returns its resolved topic, which is the concrete partition for a partitioned
  consumer, and the `segment://` topic of its segment for a queue or stream consumer, or the
  `persistent://` topic a legacy segment wraps.
  """
  @spec topic(pid()) :: String.t() | {:error, :not_found}
  def topic(consumer) do
    case Topology.kind(consumer) do
      :worker ->
        Worker.topic(consumer)

      :supervisor ->
        {:error, :not_found}

      :root ->
        Topology.topic(consumer)
    end
  catch
    :exit, _reason -> {:error, :not_found}
  end

  defp topology_workers(consumer) do
    if Topology.resource?(consumer, :consumers),
      do: consumer |> Topology.partitions() |> partition_workers(),
      else: {:error, :not_found}
  end

  # Initial discovery has no partition workers. Once constructed, their child ids remain while
  # workers restart, so this distinguishes initialization without calling the discovery process.
  defp partition_workers([]), do: :initializing

  defp partition_workers(partitions) do
    workers = for {_index, worker} <- partitions, is_pid(worker), do: worker
    unavailable? = Enum.any?(partitions, fn {_index, worker} -> not is_pid(worker) end)

    {:ready, workers, unavailable?}
  end

  @doc false
  def id(opts) do
    Keyword.get_lazy(opts, :name, fn ->
      default_name(Keyword.get(opts, :topic), Keyword.get(opts, :subscription_name))
    end)
  end

  defp default_name(topic, subscription_name), do: "#{topic}-#{subscription_name}"
end
