defmodule Pulsar.Topology.Controller do
  @moduledoc false

  # The one process that changes a resource's tree, so no two changes to it can interleave.
  # Resolution and retry happen here so the stable Pulsar.Topology root can start even while no
  # broker is available.
  #
  # A partitioned or non-partitioned topic is discovered by polling its partition metadata. A
  # scalable topic is followed instead: the broker pushes its segment layout over a session on one
  # connection, and the controller opens a new session whenever that connection is lost.
  #
  # How the tree follows the topic is the job of a strategy, chosen once when the controller
  # starts: see Pulsar.Topology.Controller.Strategy. This module keeps what they share: the
  # discovery loop with its backoff, and the layout watch's session.

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topic
  alias Pulsar.Topology.Controller.Partitions
  alias Pulsar.Topology.Controller.ProducerLayout
  alias Pulsar.Topology.Controller.QueueLayout
  alias Pulsar.Topology.Controller.StreamAssignment
  alias Pulsar.Topology.Resolver
  alias Pulsar.Topology.Root

  require Logger

  # How long to wait before looking again for a worker its supervisor is restarting.
  @restart_recheck 100

  # How long a new session may go without its first layout before it is given up on. The broker
  # answers a lookup on its own, with no request id, so nothing else would time it out.
  @layout_timeout 30_000

  # The outcome keys of a reconciliation that say what it changed.
  @changes [:added_partitions, :added_segments, :removed_segments]

  # What every strategy shares, and a field for each strategy's own state, which its init/3 sets.
  @enforce_keys [:topology, :config, :topic, :client, :strategy, :watcher, :create_if_missing, :layout_timeout]
  defstruct @enforce_keys ++
              [
                session: nil,
                status: :initializing,
                discovery_backoff: 0,
                migrated_to: nil,
                partitions: nil,
                producer: nil,
                stream: nil
              ]

  @type t :: %__MODULE__{
          topology: pid(),
          config: map(),
          topic: String.t(),
          client: atom(),
          strategy: module(),
          watcher: (String.t(), pid(), keyword() -> {:ok, pid(), non_neg_integer()} | {:error, term()}),
          create_if_missing: boolean(),
          layout_timeout: timeout(),
          session: map() | nil,
          status: :initializing | {:ready, term()},
          discovery_backoff: non_neg_integer(),
          migrated_to: String.t() | nil,
          partitions: map() | nil,
          producer: map() | nil,
          stream: map() | nil
        }

  @spec start_link({pid(), map(), keyword()}) :: GenServer.on_start()
  def start_link(args), do: GenServer.start_link(__MODULE__, args)

  @impl true
  def init({topology, config, controller_opts}) do
    opts = config.opts
    topic = Keyword.fetch!(opts, :topic)
    strategy = strategy(config, topic)

    state = %__MODULE__{
      topology: topology,
      config: config,
      topic: topic,
      client: Keyword.fetch!(opts, :client),
      strategy: strategy,
      watcher: Keyword.get(controller_opts, :watcher, &Resolver.watch_scalable_topic/3),
      create_if_missing: Keyword.get(opts, :force_create_topic, true),
      layout_timeout: Keyword.get(controller_opts, :layout_timeout, @layout_timeout)
    }

    {:ok, strategy.init(state, opts, controller_opts), {:continue, :discover}}
  end

  defp strategy(%{kind: kind, opts: opts}, topic) do
    cond do
      kind == :consumers and opts[:consumer_type] == :queue -> QueueLayout
      kind == :producers and opts[:producer_type] == :scalable -> ProducerLayout
      not Topic.scalable?(topic) -> Partitions
      opts[:consumer_type] == :stream -> StreamAssignment
      true -> QueueLayout
    end
  end

  @impl true
  def handle_continue(:discover, state), do: dispatch(state, &state.strategy.discover(&1))

  @impl true
  def handle_call(:status, _from, state), do: {:reply, state.status, state}

  @impl true
  def handle_info(:discover, state), do: dispatch(state, &state.strategy.discover(&1))

  def handle_info(
        {:scalable_topic_update, broker, %{session_id: id} = update},
        %{session: %{broker: broker, id: id, kind: :layout}} = state
      ) do
    dispatch(state, &apply_update(&1, update))
  end

  def handle_info({:scalable_topic_session_lost, broker, id}, %{session: %{broker: broker, id: id}} = state) do
    state |> drop_session() |> retry_discovery(:watch, :connection_lost)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{session: %{monitor: ref}} = state) do
    state |> drop_session() |> retry_discovery(:watch, {:broker_down, reason})
  end

  def handle_info({:layout_timeout, id}, %{session: %{id: id, epoch: nil}} = state) do
    state |> drop_session() |> retry_discovery(:watch, :layout_timeout)
  end

  def handle_info({:layout_timeout, _id}, state), do: {:noreply, state}

  # Left over from a session this controller has already replaced.
  def handle_info({event, _broker, _update}, state)
      when event in [:scalable_topic_update, :scalable_topic_session_lost] do
    {:noreply, state}
  end

  def handle_info(message, state), do: dispatch(state, &state.strategy.handle_info(message, &1))

  # A strategy's last handle_info/2 clause, for a message it does not expect: logged and ignored,
  # as a GenServer does.
  def unexpected(message, state) do
    Logger.warning("Topology controller for #{state.topic} received an unexpected message: #{inspect(message)}")
    {:noreply, state}
  end

  # The strategy decides the status. Whichever message makes a resource ready, the controller
  # reports it, once each time it becomes ready.
  defp dispatch(state, callback) do
    result = callback.(state)

    case {state.status, result} do
      {{:ready, _shape}, _result} ->
        :ok

      {_status, {:noreply, %{status: {:ready, _shape} = status}}} ->
        Logger.info("Topology for #{state.topic} is ready: #{inspect(status)}")

      _other ->
        :ok
    end

    result
  end

  # A session can deliver its first snapshot after a newer update, as Pulsar 5.0.1's watch does,
  # and a topic created again starts its epochs over. An older layout could be either, so the
  # controller watches again rather than apply it.
  defp apply_update(%{session: %{epoch: previous}} = state, %{error: nil, dag: %{epoch: epoch}})
       when is_integer(previous) and is_integer(epoch) and epoch < previous do
    Logger.debug("Layout epoch #{epoch} of #{state.topic} is older than #{previous}; watching it again")
    state = drop_session(state)
    state.strategy.discover(state)
  end

  defp apply_update(state, %{error: nil, dag: %Binary.ScalableTopicDAG{epoch: epoch} = dag} = update)
       when is_integer(epoch) do
    if from_before_migration?(state, dag) do
      Logger.debug("Layout of #{state.topic} is from before its migration; watching it again")
      state = drop_session(state)
      state.strategy.discover(state)
    else
      state = follow_migration(state, dag, update)
      state.strategy.handle_layout(state, dag, update)
    end
  end

  defp apply_update(state, %Binary.CommandScalableTopicUpdate{error: error, message: message}) when error != nil do
    state |> drop_session() |> retry_or_fail(:watch, {:scalable_topic_lookup_failed, {error, message}})
  end

  # The broker closes the session itself once this controller exits.
  defp apply_update(state, _update), do: fail_discovery(state, :layout, :malformed_scalable_topic_update)

  # A regular topic is scalable once a layout has a segment of its own, not one that wraps the
  # regular topic: it has been migrated. The controller watches it by its scalable name from then
  # on, since the broker deletes the regular topic, and what was granted on it, once drained.
  defp follow_migration(%{migrated_to: nil, topic: topic} = state, dag, %{resolved_topic_name: "topic://" <> _ = name}) do
    if not Topic.scalable?(topic) and Enum.any?(dag.segments, &is_nil(&1.legacy_topic_name)),
      do: %{state | migrated_to: name},
      else: state
  end

  defp follow_migration(state, _dag, _update), do: state

  # A migration is one way, and its first layout has epoch 0, as the layout wrapping the regular
  # topic before it has, so only its segments tell a layout from before it, which the session's
  # first snapshot can be once a migration has overtaken it.
  defp from_before_migration?(%{migrated_to: nil}, _dag), do: false
  defp from_before_migration?(_state, %{segments: []}), do: false
  defp from_before_migration?(_state, dag), do: Enum.all?(dag.segments, &is_binary(&1.legacy_topic_name))

  ## Shared by the strategies

  def retry_or_fail(state, stage, reason) do
    if Backoff.retryable?(reason), do: retry_discovery(state, stage, reason), else: fail_discovery(state, stage, reason)
  end

  def retry_discovery(state, stage, reason) do
    wait = Backoff.next(state.discovery_backoff)

    Logger.log(
      Backoff.log_level(wait),
      "Topology #{stage_label(stage)} for #{state.topic} failed: #{inspect(reason)}; retrying in #{wait}ms"
    )

    Process.send_after(self(), :discover, wait)
    {:noreply, %{state | discovery_backoff: wait}}
  end

  def fail_discovery(state, stage, reason) do
    Logger.error("Topology #{stage_label(stage)} for #{state.topic} failed terminally: #{inspect(reason)}")
    {:stop, reason, state}
  end

  defp stage_label(:metadata), do: "metadata discovery"
  defp stage_label(:reconciliation), do: "reconciliation after metadata discovery"
  defp stage_label(:watch), do: "segment layout watch"
  defp stage_label(:layout), do: "reconciliation after a segment layout update"

  # Every segment of a layout, sealed ones included. A segment is known by its id and creation
  # time, since a topic deleted and created again numbers its segments from zero.
  def segments(state, dag, update) do
    parent = update.resolved_topic_name || state.topic

    Enum.reduce_while(dag.segments, {:ok, []}, fn
      %Binary.SegmentInfoProto{segment_id: id, hash_start: first, hash_end: last, created_at_ms: created_at} = segment,
      {:ok, acc}
      when is_integer(id) and is_integer(first) and is_integer(last) and is_integer(created_at) ->
        case segment_topic(parent, segment) do
          nil ->
            {:halt, {:error, :malformed_scalable_topic_update}}

          topic ->
            segment = %{
              id: id,
              created_at: identity(segment),
              topic: topic,
              hash_range: {first, last},
              entry_bucket_splits: segment.entry_bucket_splits,
              active?: segment.state == :ACTIVE
            }

            {:cont, {:ok, [segment | acc]}}
        end

      _segment, _acc ->
        {:halt, {:error, :malformed_scalable_topic_update}}
    end)
  end

  defp segment_topic(_parent, %{legacy_topic_name: topic}) when is_binary(topic), do: topic

  defp segment_topic("topic://" <> _ = parent, segment) do
    Topic.segment(parent, segment.hash_start, segment.hash_end, segment.segment_id)
  end

  defp segment_topic(_parent, _segment), do: nil

  # The broker makes up an active legacy segment for each partition of a regular topic at every
  # lookup, with the lookup's time as its creation time, so it is known by the topic it wraps
  # instead. A migration seals it, which makes it a segment of its own, with a creation time
  # that lasts, and starts its worker again as a sealed segment's.
  defp identity(%{legacy_topic_name: topic, state: :ACTIVE}) when is_binary(topic), do: :erlang.phash2(topic)
  defp identity(%{created_at_ms: created_at}), do: created_at

  # A layout or assignment has been applied: the session has answered, and its epoch is the one a
  # later one must not be older than.
  def layout_applied(%{session: session} = state, epoch) do
    Process.cancel_timer(session.timer)
    %{state | session: %{session | epoch: epoch}, discovery_backoff: 0}
  end

  # Sends `message` to this controller once a worker its supervisor is restarting may be running.
  def recheck(message), do: Process.send_after(self(), message, @restart_recheck)

  # How every scalable strategy starts: by watching the topic's segment layout.
  def watch_layout(state) do
    Logger.debug("Watching the segment layout of #{state.topic}")

    case watch(state) do
      {:ok, session} -> {:noreply, %{state | session: session}}
      {:error, reason} -> retry_or_fail(state, :watch, reason)
    end
  end

  defp watch(state) do
    watch_opts = [client: state.client, create_if_missing: state.create_if_missing]

    case span(:discovery, state, %{}, fn -> call_watcher(state, watch_opts) end) do
      {:ok, {broker, id}} ->
        {:ok, session(state, broker, id, :layout)}

      {:error, _reason} = error ->
        error
    end
  end

  def session(state, broker, id, kind) do
    timer = Process.send_after(self(), {:layout_timeout, id}, state.layout_timeout)
    %{broker: broker, id: id, monitor: Process.monitor(broker), timer: timer, epoch: nil, kind: kind}
  end

  defp call_watcher(state, watch_opts) do
    case state.watcher.(state.migrated_to || state.topic, self(), watch_opts) do
      {:ok, broker, id} -> {:ok, {broker, id}}
      {:error, _reason} = error -> error
    end
  catch
    kind, reason -> {:error, {:resolver_failed, kind, reason}}
  end

  def drop_session(%{session: %{broker: broker, id: id, monitor: monitor, timer: timer}} = state) do
    Process.cancel_timer(timer)
    Process.demonitor(monitor, [:flush])
    Pulsar.Broker.unwatch_scalable_topic(broker, id)
    %{state | session: nil}
  end

  # Applies a change to the tree as a reconciliation span, and logs what it changed. `fun`
  # returns {:ok, outcome}, whose added and removed lists say what changed, or {:error, reason}.
  def reconcile(state, metadata, fun) do
    with {:ok, outcome} = result <- span(:reconciliation, state, metadata, fun) do
      summary =
        metadata |> Map.merge(outcome) |> Enum.sort() |> Enum.map_join(", ", fn {k, v} -> "#{k}=#{inspect(v)}" end)

      if Enum.any?(@changes, &(Map.get(outcome, &1, []) != [])) do
        Logger.info("Topology reconciliation for #{state.topic} changed topology: #{summary}")
      else
        Logger.debug("Topology reconciliation for #{state.topic} completed: #{summary}")
      end

      result
    end
  end

  # A producer and a stream consumer keep a segment that leaves their layout or assignment until
  # its worker is done with it. A pass only adds segments, and each is removed on its own.
  def add_segments(state, metadata, segments) do
    reconcile(state, metadata, fn ->
      with {:ok, added} <- Root.add_segments(state.topology, segments, state.config),
           do: {:ok, %{added_segments: added, removed_segments: []}}
    end)
  end

  def remove_segment(state, {:segment, segment, _key} = child_id) do
    reconcile(state, %{}, fn ->
      Root.remove_segment(state.topology, child_id)
      {:ok, %{added_segments: [], removed_segments: [segment]}}
    end)

    :ok
  end

  def span(event, state, metadata, fun) do
    metadata = Map.merge(%{topic: state.topic, client: state.client, status: state.status}, metadata)

    :telemetry.span([:pulsar, :topology, event], metadata, fn ->
      result = fun.()
      {result, Map.merge(metadata, result_metadata(result))}
    end)
  end

  defp result_metadata({:ok, partitions}) when is_integer(partitions) do
    %{success: true, partition_count: partitions}
  end

  defp result_metadata({:ok, outcome}) when is_map(outcome), do: Map.put(outcome, :success, true)
  defp result_metadata({:ok, _session}), do: %{success: true}
  defp result_metadata({:error, reason}), do: %{success: false, error: reason}
end
