defmodule Pulsar.Producer do
  @moduledoc """
  A producer publishes messages to a topic.

  This module is how you add, publish through and stop producers. To declare them
  on a client instead, so they start and restart with it, see `Pulsar.Client`.

  `send/3` publishes, taking a producer's pid or the name it was registered under:

      {:ok, message_id} = Pulsar.Producer.send(:audit, "payload")

  A partitioned topic needs nothing special at the call site: messages are routed across
  partitions, honouring a message's `:partition_key` when one is set. A Pulsar 5 scalable topic
  (`topic://`) needs a scalable producer, `producer_type: :scalable`, which follows its segments
  as they split and merge. A scalable producer of a regular topic publishes to it the same way,
  and keeps publishing when the topic is migrated to a scalable one. See the
  [Scalable Topics](scalable_topics.md) guide.

  `start/1` adds a producer to a running client and `stop/2` removes it. Operations target
  the logical producer by its stable root or registered name without exposing its partition
  workers. `await_ready/2` waits for its topology and configured workers when an operation
  must not observe asynchronous startup.

  ## Options

  #{Pulsar.Producer.Options.docs()}
  """

  alias Pulsar.Backoff
  alias Pulsar.Client
  alias Pulsar.Hash
  alias Pulsar.Producer.Options
  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData
  alias Pulsar.Topology
  alias Pulsar.Topology.Root

  @typedoc """
  What a chunked send is answered with, since its message spans several broker messages.
  """
  @type chunked_message_id :: %{
          first_chunk_message_id: MessageIdData.t(),
          last_chunk_message_id: MessageIdData.t(),
          uuid: String.t(),
          num_chunks: pos_integer()
        }

  @typedoc """
  What `send/3` is answered with. `:deduplicated` carries no message id because the broker
  assigned none; see `send/3`.
  """
  @type send_result :: MessageIdData.t() | chunked_message_id() | :deduplicated

  @doc false
  def child_spec(opts), do: Root.child_spec(__MODULE__, id(opts), opts)

  @doc """
  Starts a producer, linked to the calling process.

  Returns the stable producer root. See the module documentation for the options.
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    opts = Options.validate!(opts)
    client = Keyword.fetch!(opts, :client)

    with {:ok, instance_id} <- Client.instance_id(client) do
      name = id(opts)
      registration = {:via, Registry, {Client.registry(:producers, client), name}}
      opts = Keyword.put_new_lazy(opts, :name, fn -> "#{name}-#{instance_id}" end)

      Root.start_link(Worker, [name: registration], :producers, opts)
    end
  end

  @doc false
  # For a producer owned by another resource: nothing outside that owner should resolve or stop it,
  # and it must not depend on a registry belonging to a branch that restarts separately from it.
  @spec start_link_unregistered(keyword()) :: Supervisor.on_start()
  def start_link_unregistered(opts) do
    opts = Options.validate!(opts)
    client = Keyword.fetch!(opts, :client)

    with {:ok, instance_id} <- Client.instance_id(client) do
      Root.start_link(Worker, [], :producers, Keyword.put(opts, :name, "#{id(opts)}-#{instance_id}"))
    end
  end

  @doc """
  Adds a producer to a running client.

  For producers whose set is only known at runtime. Prefer the client's `:producers` for
  ones known up front: a producer added here is not recreated if the client restarts.

  Returns once the stable producer supervisor has been registered. Topic discovery and
  worker initialization continue asynchronously. Until they complete, publishing returns
  `{:error, :not_ready}`, or waits if `send/3` is given a positive, finite `:timeout`.
  """
  @spec start(keyword() | String.t()) :: DynamicSupervisor.on_start_child()
  def start(topic) when is_binary(topic), do: start(topic: topic)

  def start(opts) when is_list(opts) do
    opts = Options.validate!(opts)
    client = Keyword.fetch!(opts, :client)

    Client.start_resource(Client.resource_supervisor(:producers, client), {__MODULE__, opts})
  end

  @doc """
  Same as `start/1`, with the topic given positionally.
  """
  @spec start(String.t(), keyword()) :: DynamicSupervisor.on_start_child()
  def start(topic, opts) when is_binary(topic), do: start(Keyword.put(opts, :topic, topic))

  @doc """
  Waits for a producer and all its configured workers to be ready.

  Takes the stable root returned by `start/1` or its registered name. A named producer is
  resolved repeatedly, so the wait also tolerates its client or resource branch restarting.
  A root that belongs to a consumer returns `{:error, :not_found}` without waiting.

  Readiness means initial topic discovery and topology construction have completed, and every
  configured worker has registered with its broker. A worker that repeatedly fails registration
  causes the wait to time out. Readiness is a snapshot: it does not guarantee continued broker
  availability or prevent a worker from restarting immediately afterward.

  Options:

  - `:timeout` - maximum time to wait in milliseconds, or `:infinity`; defaults to 5 seconds
  - `:client` - client name or pid used to resolve a producer name; defaults to `:default`
  """
  @spec await_ready(pid() | String.t() | atom(), keyword()) ::
          :ok | {:error, :not_found | :timeout}
  def await_ready(producer, opts \\ []), do: Topology.await_ready(producer, :producers, opts)

  @doc """
  Publishes a message, given a producer's pid or name.

  A name no producer is registered under returns `{:error, :not_found}`, as does a root that
  belongs to a consumer.

  Returns `{:error, :not_ready}` until it can publish: while its topic topology is being
  discovered, while the partition it routed to is between lives, and while the worker it
  reached is still registering with its broker. With a positive, finite `:timeout` it waits for
  a worker instead, and needs only the one the message is routed to, where `await_ready/2`
  waits for all of them. It never moves to another producer that takes the name: one that stops
  during the wait answers `{:error, :not_found}` or `{:error, {:producer_died, reason}}`.

  A message too large for the broker is refused here rather than sent, since the broker would
  answer it by closing a connection shared with every other producer and consumer:

  - `{:error, :message_too_large}` for a message, or a whole batch, that does not fit. With
    `:chunking_enabled` the payload is split to fit, so this only surfaces if the broker's
    limit is not yet known to the producer
  - `{:error, :metadata_too_large}` with `:chunking_enabled`, when `:properties` and the rest
    of the metadata leave no room for a payload to be split into

  A producer already carrying `:max_pending_messages` refuses with
  `{:error, :producer_queue_full}` rather than taking on more.

  A producer that loses its broker once it has been ready, because the broker closed it, as a
  topic unload does, or because its connection went down, registers again by itself. Meanwhile it
  keeps the messages it had sent but not had acknowledged, takes new ones, and once ready
  sends them all in the order it took them. A send can therefore take longer across a
  reconnection, but it is not failed by one. `:send_timeout` and `:max_pending_messages` still
  apply while it waits, however long the broker refuses to register it again. A producer the broker
  fences off because a newer one has had the topic since answers every send, held or new, with
  `{:error, {:ProducerFenced, message}}`, and stops asking for the topic.

  A broker that fails to store a message, as when its storage is briefly unavailable, is treated
  the same way: the producer registers again, after a short wait that grows while the broker keeps
  failing, and sends again what it had not had acknowledged, as the Java client does. A broker that
  refuses a message, such as one over the topic's size limit, answers every send in its entry with
  `{:error, {:NotAllowedError, reason}}`.

  Calling `send/3` from the selected producer worker returns `{:error, :calling_self}`.

  `{:error, :send_timeout}` is the other shape: the broker did not acknowledge the message
  within `:send_timeout`. **It does not say the message was not published**, only that nothing
  came back in time. A retry publishes under a fresh sequence id, which the broker's
  deduplication does not match against the first attempt, so it can duplicate the message.

  A successful send answers with the broker's message id, or with a `t:chunked_message_id/0`
  when `:chunking_enabled` split the payload.

  With `:batch_enabled` it answers when the broker acknowledges the entry the message was
  batched into, not when the message joins the batch, so the wait includes up to
  `:flush_interval` before anything is sent at all.

  On a topic with deduplication enabled it can instead answer `{:ok, :deduplicated}`: the broker
  recognised the sequence id as one it had already stored, kept the message it had, and assigned
  this call no message id. A message sent again after a reconnection keeps its sequence id, so one
  the broker had stored before the connection went down is answered this way. So is a chunked
  message the broker had stored part of: the stored chunks were never acknowledged with a message
  id, so no chunked message id can be given. Deduplication matches on the sequence id alone and never on the
  payload, so the message it kept is not necessarily the one passed here. Before 3.0 this was
  reported as `{:ok, message_id}`, with a message id referring to nothing.

  ## Options

  - `:partition_key` - decides the partition of a partitioned topic, hashed under the
    producer's `:hashing_scheme`, and is carried with the message so a `:key_shared`
    subscription can use it. Must be a binary; before 3.0 any term was accepted here
  - `:properties` - a map of user properties carried with the message
  - `:event_time` - the message's event time, in milliseconds
  - `:deliver_at_time` / `:deliver_after` - delayed delivery. `:deliver_after` counts from this
    call. The broker delays whole entries, so a delayed message is published on its own rather
    than joining a batch
  - `:timeout` - how long to wait, in milliseconds, for a worker to take the message and the
    broker to answer, returning `{:error, :timeout}` if it passes. Giving up does not cancel a send
    that reached a worker, or the router of a scalable producer, so the message may still be
    published, including by a worker that was registering when it arrived. Defaults to `:infinity`,
    which makes one attempt. With the default producer settings, `:send_timeout` remains the
    deadline; if `:send_timeout` is disabled, the wait can be unbounded. `:send_timeout` is counted
    from when the producer takes the message, so it does not bound the wait for a producer that has
    not finished registering
  - `:client` - the client to resolve a producer name against

  ## Examples

      {:ok, message_id} = Pulsar.Producer.send(:audit, "payload")
      {:ok, message_id} = Pulsar.Producer.send(:audit, "payload", partition_key: "tenant-1")
  """
  @spec send(pid() | String.t() | atom(), binary(), keyword()) ::
          {:ok, send_result()} | {:error, term()}
  def send(producer, message, opts \\ [])

  def send(producer, message, opts)
      when (is_pid(producer) or is_binary(producer) or is_atom(producer)) and is_binary(message) do
    case Keyword.get(opts, :timeout, :infinity) do
      timeout when is_integer(timeout) and timeout > 0 ->
        deadline = Topology.deadline(timeout)

        with {:ok, producer, kind} <- resolve(producer, opts),
             do: send_by(deadline, producer, kind, message, fix_delivery(opts))

      timeout ->
        with {:ok, ref} <- send_async(producer, message, opts), do: await(ref, timeout)
    end
  end

  # Whatever answers `:not_ready` has not taken the message, so it is safe to try again.
  defp send_by(deadline, producer, kind, message, opts) do
    result =
      if Topology.remaining(deadline) == 0,
        do: {:error, :timeout},
        else: publish(producer, kind, message, opts, deadline)

    with {:error, :not_ready} <- result do
      # A short wait throughout, so that a worker ready late in the timeout still gets the message.
      Process.sleep(min(Backoff.next(0), Topology.remaining(deadline)))
      send_by(deadline, producer, kind, message, opts)
    end
  end

  defp publish(producer, kind, message, opts, deadline) do
    with {:ok, ref} <- publish_async(producer, kind, message, opts, deadline),
         do: await(ref, Topology.remaining(deadline))
  end

  @doc """
  Starts publishing without waiting for the broker and returns a reference for `await/2`.

  Takes the same options as `send/3`, except `:timeout`, which belongs to `await/2`. Calls from
  one process that route to the same partition are handed to the producer in order.

      {:ok, first} = Pulsar.Producer.send_async(:audit, "one")
      {:ok, second} = Pulsar.Producer.send_async(:audit, "two")

      {:ok, _message_id} = Pulsar.Producer.await(first)
      {:ok, _message_id} = Pulsar.Producer.await(second)

  The process that calls `send_async/3` must also call `await/2`, because the reply and the
  producer's `:DOWN` message arrive in its mailbox. If the reference is never awaited, the reply
  remains unread there.

  Routing failures, such as a producer still discovering its topology, are returned immediately.
  Once a worker accepts the send, producer errors such as a full queue are returned by `await/2`.
  """
  @spec send_async(pid() | String.t() | atom(), binary(), keyword()) ::
          {:ok, reference()} | {:error, term()}
  def send_async(producer, message, opts \\ [])

  def send_async(producer, message, opts)
      when (is_pid(producer) or is_binary(producer) or is_atom(producer)) and is_binary(message) do
    with {:ok, producer, kind} <- resolve(producer, opts),
         do: publish_async(producer, kind, message, fix_delivery(opts), :infinity)
  end

  # Once per send, as a root that has since stopped would read as a worker. Only roots have names.
  defp resolve(producer, _opts) when is_pid(producer), do: {:ok, producer, Topology.kind(producer)}

  defp resolve(name, opts) do
    with {:ok, root} <- Client.lookup(:producers, name, Keyword.get(opts, :client, :default)), do: {:ok, root, :root}
  end

  @doc """
  Waits for a send started by `send_async/3`, answering as `send/3` would have in one attempt: a
  worker that is not ready is reported as `{:error, :not_ready}`, not waited for.

  A producer that goes down before answering is reported as `{:error, {:producer_died, reason}}`.

  Each reference can be awaited once. The default timeout is `:infinity`; when the producer's
  `:send_timeout` is disabled, this can wait indefinitely. A finite timeout abandons the wait
  without cancelling the send, so the message may still be published. It also consumes the
  reference: a late answer is dropped and cannot be recovered by calling `await/2` again.
  """
  @spec await(reference(), timeout()) :: {:ok, send_result()} | {:error, term()}
  def await(ref, timeout \\ :infinity) when is_reference(ref) do
    receive do
      {^ref, reply} ->
        Process.demonitor(ref, [:flush])
        reply

      {:DOWN, ^ref, :process, _pid, reason} ->
        {:error, {:producer_died, reason}}
    after
      timeout ->
        Process.demonitor(ref, [:flush])
        {:error, :timeout}
    end
  end

  @doc """
  Stops a producer, given its pid or its name.

  A pid must be the stable root returned by `start/1` or `start_link/1`. Worker pids are not
  producer roots and return `{:error, :not_found}` here.

  A root started as a static child is `:permanent`, but stopping it goes through its supervisor
  rather than exiting it, so it stays stopped; its child spec remains in that tree as
  `:undefined` until the supervisor restarts.

  `:client` selects which client to resolve a name through, and is not needed for a pid: the
  supervisor that owns a root is read from the root itself.
  """
  @spec stop(pid() | String.t() | atom(), keyword()) :: :ok | {:error, :not_found}
  def stop(producer, opts \\ [])

  def stop(producer, _opts) when is_pid(producer) do
    if Topology.resource?(producer, :producers) do
      Topology.stop(producer)
    else
      {:error, :not_found}
    end
  end

  def stop(name, opts) when is_binary(name) or is_atom(name) do
    case Client.lookup(:producers, name, Keyword.get(opts, :client, :default)) do
      {:ok, producer} -> stop(producer, opts)
      {:error, :not_found} = error -> error
    end
  end

  # Use the monitor alias as the reply tag so `await/2` receives either the reply or `:DOWN`.
  # Demonitoring deactivates the alias, which drops replies that arrive after a timeout.
  defp publish_async(producer, kind, message, opts, deadline) do
    with {:ok, worker} <- resolve_worker(producer, kind, opts, deadline) do
      if Topology.remaining(deadline) == 0,
        do: {:error, :timeout},
        else: hand_over(worker, message, opts)
    end
  catch
    :exit, {:timeout, {GenServer, :call, _call}} -> {:error, :timeout}
    :exit, reason -> {:error, {:producer_died, reason}}
  end

  defp hand_over(worker, _message, _opts) when worker == self(), do: {:error, :calling_self}

  # The router answers `:calling_self` itself, for a send it would route to its caller.
  defp hand_over({:router, router}, message, opts) do
    ref = Process.monitor(router, alias: :demonitor)
    GenServer.cast(router, {:route, message, opts, {ref, ref}, self()})

    {:ok, ref}
  end

  defp hand_over(worker, message, opts) do
    ref = Process.monitor(worker, alias: :demonitor)
    GenServer.cast(worker, {:send_message, message, opts, {ref, ref}})

    {:ok, ref}
  end

  # A delay counts from this call, however long the send then waits for a producer, or moves
  # between the segments of a scalable topic.
  defp fix_delivery(opts) do
    case {Keyword.pop(opts, :deliver_after), Keyword.get(opts, :deliver_at_time)} do
      {{nil, opts}, _at} ->
        opts

      {{_delay, opts}, at} when not is_nil(at) ->
        opts

      {{delay, opts}, nil} when is_integer(delay) ->
        Keyword.put(opts, :deliver_at_time, System.system_time(:millisecond) + delay)

      {{_delay, _opts}, nil} ->
        raise ArgumentError, ":deliver_after must be an integer number of milliseconds"
    end
  end

  defp resolve_worker(worker, :worker, _opts, _deadline), do: {:ok, worker}
  defp resolve_worker(_supervisor, :supervisor, _opts, _deadline), do: {:error, :not_found}

  defp resolve_worker(root, :root, opts, deadline) do
    case Topology.routing(root, Topology.remaining(deadline)) do
      {:router, router} -> route_scalable(router, opts)
      {:partitions, partitions, hashing_scheme} -> route(partitions, hashing_scheme, opts, deadline)
      {:error, :not_found} = error -> error
    end
  end

  # A key is checked here, so that a bad one fails its caller rather than the router.
  defp route_scalable(router, opts) do
    case Keyword.get(opts, :partition_key) do
      key when is_binary(key) or is_nil(key) -> with {:ok, router} <- available(router), do: {:ok, {:router, router}}
      _key -> raise ArgumentError, ":partition_key must be a binary"
    end
  end

  defp route([], _hashing_scheme, _opts, _deadline), do: {:error, :not_ready}

  defp route(partitions, hashing_scheme, opts, deadline) do
    # Missing partitions are added highest-first, so the contiguous width stays at the old
    # modulus until every new slot exists. Restarting partitions remain present and retain their
    # slot, avoiding a temporary key remap during either growth or recovery.
    case routing_width(partitions) do
      0 ->
        {:error, :not_ready}

      width ->
        index = select_partition(opts, hashing_scheme, width)

        case List.keyfind(partitions, index, 0) do
          {_index, partition} -> partition |> Topology.partition_worker(Topology.remaining(deadline)) |> available()
          nil -> {:error, {:partition_not_found, index}}
        end
    end
  end

  defp routing_width(partitions) do
    partitions
    |> Enum.map(&elem(&1, 0))
    |> Enum.sort()
    |> Enum.reduce_while(0, fn index, width ->
      if index == width, do: {:cont, width + 1}, else: {:halt, width}
    end)
  end

  defp select_partition(opts, hashing_scheme, partitions) do
    case Keyword.get(opts, :partition_key) do
      nil -> Enum.random(0..(partitions - 1))
      partition_key -> Hash.partition(hashing_scheme, partition_key, partitions)
    end
  end

  defp available(worker) when is_pid(worker), do: {:ok, worker}
  defp available(_not_running), do: {:error, :not_ready}

  @doc false
  def id(opts), do: Keyword.get_lazy(opts, :name, fn -> default_name(Keyword.get(opts, :topic)) end)

  defp default_name(topic), do: "#{topic}-producer"
end
