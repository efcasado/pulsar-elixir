defmodule Pulsar.Topology.Controller do
  @moduledoc false

  # The one process that changes a resource's tree, so no two changes to it can interleave.
  # Resolution and retry happen here so the stable Pulsar.Topology root can start even while no
  # broker is available.
  #
  # A partitioned or non-partitioned topic is discovered by polling its partition metadata. A
  # scalable topic is followed instead: the broker pushes its segment layout over a session on one
  # connection, and the controller opens a new session whenever that connection is lost.

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topic
  alias Pulsar.Topology
  alias Pulsar.Topology.Resolver
  alias Pulsar.Topology.Root

  require Logger

  # How long a new session may go without its first layout before it is given up on. The broker
  # answers a lookup on its own, with no request id, so nothing else would time it out.
  @layout_timeout 30_000

  @spec start_link({pid(), map(), keyword()}) :: GenServer.on_start()
  def start_link(args), do: GenServer.start_link(__MODULE__, args)

  @impl true
  def init({topology, config, controller_opts}) do
    opts = config.opts
    topic = Keyword.fetch!(opts, :topic)

    state = %{
      topology: topology,
      config: config,
      topic: topic,
      client: Keyword.fetch!(opts, :client),
      discovery_interval: Keyword.fetch!(opts, :partition_discovery_interval_ms),
      resolver: Keyword.get(controller_opts, :resolver, &Resolver.partition_count/2),
      watcher: Keyword.get(controller_opts, :watcher, &Resolver.watch_scalable_topic/3),
      scalable?: Topic.scalable?(topic),
      stream: stream_state(opts, controller_opts),
      create_if_missing: Keyword.get(opts, :force_create_topic, true),
      layout_timeout: Keyword.get(controller_opts, :layout_timeout, @layout_timeout),
      session: nil,
      status: :initializing,
      desired: nil,
      discovery_backoff: 0
    }

    {:ok, state, {:continue, :discover}}
  end

  defp stream_state(opts, controller_opts) do
    if opts[:scalable_consumer_type] == :stream do
      local_name = Keyword.fetch!(opts, :name)
      name = if is_atom(local_name), do: "atom-#{local_name}", else: "string-#{local_name}"
      client = Keyword.fetch!(opts, :client)

      # The controller identifies a session by name. Distinct clients can use the same local
      # name, while reopening the session on this client must reuse the original identity.
      wire_name =
        case Pulsar.Client.instance_id(client) do
          {:ok, instance} -> "#{name}-#{instance}"
          {:error, :client_not_found} -> name
        end

      %{
        wire_name: wire_name,
        subscribe: Keyword.get(controller_opts, :subscriber, &Resolver.subscribe_scalable_topic/4),
        assignment: nil,
        drains: %{}
      }
    end
  end

  @impl true
  def handle_continue(:discover, state), do: discover(state)

  @impl true
  def handle_call(:status, _from, state), do: {:reply, state.status, state}

  @impl true
  def handle_info(:discover, state), do: discover(state)

  def handle_info(
        {:scalable_topic_update, broker, %{session_id: id} = update},
        %{session: %{broker: broker, id: id, kind: :layout}} = state
      ) do
    apply_update(state, update)
  end

  def handle_info(
        {:scalable_assignment, broker, id, assignment},
        %{session: %{broker: broker, id: id, kind: :assignment}} = state
      ) do
    apply_assignment(state, assignment)
  end

  def handle_info({:scalable_assignment, _broker, _id, _assignment}, state), do: {:noreply, state}

  def handle_info({:scalable_topic_session_lost, broker, id}, %{session: %{broker: broker, id: id}} = state) do
    state |> drop_session() |> retry_discovery(:watch, :connection_lost)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{session: %{monitor: ref}} = state) do
    state |> drop_session() |> retry_discovery(:watch, {:broker_down, reason})
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{stream: %{drains: drains}} = state)
      when is_map_key(drains, ref) do
    {child_id, drains} = Map.pop!(drains, ref)

    if !(callback_completion?(state, child_id, reason) and assigned?(child_id, state.stream.assignment)) do
      :ok = Root.remove_segment(state.topology, child_id)
    end

    reconcile_assignment(put_in(state.stream.drains, drains))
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

  defp discover(%{scalable?: true} = state) do
    Logger.debug("Watching the segment layout of #{state.topic}")

    case watch(state) do
      {:ok, session} -> {:noreply, %{state | session: session}}
      {:error, reason} -> retry_or_fail(state, :watch, reason)
    end
  end

  defp discover(state) do
    Logger.debug("Discovering topology metadata for #{state.topic}")

    case resolve_metadata(state) do
      {:ok, desired} ->
        Logger.debug("Topology metadata for #{state.topic} reports #{desired} partitions")

        case reconcile(state, desired) do
          {:ok, outcome} -> ready(state, outcome)
          {:error, reason} -> fail_discovery(state, :reconciliation, reason)
        end

      {:error, reason} ->
        retry_or_fail(state, :metadata, reason)
    end
  end

  defp retry_or_fail(state, stage, reason) do
    if Backoff.retryable?(reason), do: retry_discovery(state, stage, reason), else: fail_discovery(state, stage, reason)
  end

  defp retry_discovery(state, stage, reason) do
    wait = Backoff.next(state.discovery_backoff)

    Logger.warning("Topology #{stage_label(stage)} for #{state.topic} failed: #{inspect(reason)}; retrying in #{wait}ms")

    Process.send_after(self(), :discover, wait)
    {:noreply, %{state | discovery_backoff: wait}}
  end

  defp fail_discovery(state, stage, reason) do
    Logger.error("Topology #{stage_label(stage)} for #{state.topic} failed terminally: #{inspect(reason)}")
    {:stop, reason, state}
  end

  defp stage_label(:metadata), do: "metadata discovery"
  defp stage_label(:reconciliation), do: "reconciliation after metadata discovery"
  defp stage_label(:watch), do: "segment layout watch"
  defp stage_label(:layout), do: "reconciliation after a segment layout update"

  defp watch(state) do
    watch_opts = [client: state.client, create_if_missing: state.create_if_missing]

    case span(:discovery, state, %{}, fn -> call_watcher(state, watch_opts) end) do
      {:ok, {broker, id}} ->
        {:ok, session(state, broker, id, :layout)}

      {:error, _reason} = error ->
        error
    end
  end

  defp session(state, broker, id, kind) do
    timer = Process.send_after(self(), {:layout_timeout, id}, state.layout_timeout)
    %{broker: broker, id: id, monitor: Process.monitor(broker), timer: timer, epoch: nil, kind: kind}
  end

  defp call_watcher(state, watch_opts) do
    case state.watcher.(state.topic, self(), watch_opts) do
      {:ok, broker, id} -> {:ok, {broker, id}}
      {:error, _reason} = error -> error
    end
  catch
    kind, reason -> {:error, {:resolver_failed, kind, reason}}
  end

  defp drop_session(%{session: %{broker: broker, id: id, monitor: monitor, timer: timer}} = state) do
    Process.cancel_timer(timer)
    Process.demonitor(monitor, [:flush])
    Pulsar.Broker.unwatch_scalable_topic(broker, id)
    %{state | session: nil}
  end

  defp apply_update(
         %{stream: stream} = state,
         %Binary.CommandScalableTopicUpdate{error: nil, dag: %Binary.ScalableTopicDAG{} = dag} = update
       )
       when not is_nil(stream) do
    lookup_broker = state.session.broker
    state = drop_session(state)

    command = %Binary.CommandScalableTopicSubscribe{
      topic: update.resolved_topic_name || state.topic,
      subscription: Keyword.fetch!(state.config.opts, :subscription_name),
      consumer_name: state.stream.wire_name,
      consumer_type: :STREAM
    }

    case subscribe(state, dag, lookup_broker, command) do
      {:ok, broker, id} -> {:noreply, %{state | session: session(state, broker, id, :assignment)}}
      {:error, reason} -> retry_or_fail(state, :watch, reason)
    end
  end

  # Every layout the broker pushes is applied, as the Java client does: applying one is
  # idempotent, and a layout repeated by the broker changes nothing.
  defp apply_update(state, %Binary.CommandScalableTopicUpdate{error: nil, dag: %Binary.ScalableTopicDAG{} = dag} = update) do
    with {:ok, segments} <- segments(dag, update.resolved_topic_name || state.topic),
         {:ok, outcome} <- reconcile_segments(state, dag.epoch, segments) do
      Process.cancel_timer(state.session.timer)
      ready(%{state | session: %{state.session | epoch: dag.epoch}}, outcome)
    else
      {:error, reason} -> fail_discovery(state, :layout, reason)
    end
  end

  defp apply_update(state, %Binary.CommandScalableTopicUpdate{error: error, message: message}) when error != nil do
    state |> drop_session() |> retry_or_fail(:watch, {:scalable_topic_lookup_failed, {error, message}})
  end

  # The broker closes the session itself once this controller exits.
  defp apply_update(state, _update), do: fail_discovery(state, :layout, :malformed_scalable_topic_update)

  defp subscribe(state, dag, lookup_broker, command) do
    url = dag.controller_broker_url_tls || dag.controller_broker_url
    state.stream.subscribe.(url, lookup_broker, command, state.client)
  catch
    kind, reason -> {:error, {:resolver_failed, kind, reason}}
  end

  defp apply_assignment(state, %Binary.CommandScalableTopicSubscribeResponse{error: error, message: message})
       when not is_nil(error) do
    state |> drop_session() |> retry_or_fail(:watch, {:scalable_topic_subscribe_failed, {error, message}})
  end

  defp apply_assignment(state, %Binary.CommandScalableTopicSubscribeResponse{assignment: assignment}) do
    apply_assignment(state, assignment)
  end

  defp apply_assignment(%{session: %{epoch: previous}} = state, %Binary.ScalableConsumerAssignment{layout_epoch: epoch})
       when is_integer(previous) and epoch < previous do
    {:noreply, state}
  end

  defp apply_assignment(state, %Binary.ScalableConsumerAssignment{layout_epoch: epoch, segments: segments})
       when is_integer(epoch) do
    Process.cancel_timer(state.session.timer)

    # The assignment has no creation times. The exact URI identifies the segment and the
    # declared bucket ranges identify the broker subscription we can keep for it.
    assignment =
      Map.new(segments, fn segment ->
        ranges = Enum.sort_by(segment.bucket_ranges, &{&1.start, &1.end})

        {{segment.segment_id, segment.segment_topic, ranges},
         %{id: segment.segment_id, topic: segment.segment_topic, bucket_ranges: ranges}}
      end)

    state = %{state | session: %{state.session | epoch: epoch}, discovery_backoff: 0}
    reconcile_assignment(put_in(state.stream.assignment, assignment))
  end

  defp apply_assignment(state, _assignment), do: fail_discovery(state, :layout, :malformed_scalable_assignment)

  defp reconcile_assignment(state) do
    existing = Root.stream_segments(state.topology)
    assignment = state.stream.assignment
    draining = MapSet.new(Map.values(state.stream.drains))
    drains = revoke_segments(state, existing, assignment, draining)
    state = put_in(state.stream.drains, drains)
    current_ids = MapSet.new(Root.stream_segments(state.topology), fn {{id, _, _}, _} -> id end)
    additions = for {{id, _, _}, segment} <- assignment, not MapSet.member?(current_ids, id), do: segment

    case Root.add_stream_segments(state.topology, additions, state.config) do
      {:ok, _added} when map_size(drains) == 0 -> {:noreply, %{state | status: {:ready, :stream}}}
      {:ok, _added} -> {:noreply, %{state | status: :initializing}}
      {:error, reason} -> fail_discovery(state, :layout, reason)
    end
  end

  defp revoke_segments(state, existing, assignment, draining) do
    Enum.reduce(existing, state.stream.drains, fn {key, {child_id, supervisor}}, drains ->
      if MapSet.member?(draining, child_id) or Map.has_key?(assignment, key) do
        drains
      else
        release_segment(state, child_id, Topology.partition_worker(supervisor), drains)
      end
    end)
  end

  # A live worker stops delivering and releases its subscription once what it delivered is
  # acknowledged. A worker its callback completed stays stopped while its segment is assigned,
  # even when the segment changes mode.
  defp release_segment(_state, child_id, worker, drains) when is_pid(worker) do
    monitor = Process.monitor(worker)
    Worker.drain(worker)
    Map.put(drains, monitor, child_id)
  end

  defp release_segment(state, child_id, worker, drains) do
    if !(worker == :undefined and assigned?(child_id, state.stream.assignment)) do
      :ok = Root.remove_segment(state.topology, child_id)
    end

    drains
  end

  defp assigned?({:segment, id, {:stream, topic, _ranges}}, assignment) do
    Enum.any?(Map.keys(assignment), &match?({^id, ^topic, _ranges}, &1))
  end

  # A worker that exited before its drain monitor was set never received the drain, and its
  # supervisor only keeps a stopped child after a successful exit.
  defp callback_completion?(state, child_id, :noproc) do
    Enum.any?(Root.stream_segments(state.topology), fn {_key, {id, supervisor}} ->
      id == child_id and Topology.partition_worker(supervisor) == :undefined
    end)
  end

  defp callback_completion?(_state, _child_id, reason), do: callback_completion?(reason)

  # A drained worker exits with {:shutdown, :segment_released}. Any other successful exit is a
  # deliberate callback completion.
  defp callback_completion?({:shutdown, :segment_released}), do: false
  defp callback_completion?({:shutdown, _reason}), do: true
  defp callback_completion?(reason), do: reason in [:normal, :shutdown]

  # Every segment in the layout is consumed, whatever its state: a sealed one can hold messages
  # the subscription has not read yet, and the broker drops a segment from the layout once its
  # retention has passed and no subscription has anything left in it.
  defp segments(dag, parent) do
    Enum.reduce_while(dag.segments, {:ok, []}, fn
      %Binary.SegmentInfoProto{segment_id: id, hash_start: first, hash_end: last, created_at_ms: created_at} = segment,
      {:ok, acc}
      when is_integer(id) and is_integer(first) and is_integer(last) and is_integer(created_at) ->
        topic = segment.legacy_topic_name || Topic.segment(parent, first, last, id)
        {:cont, {:ok, [%{id: id, created_at: created_at, topic: topic} | acc]}}

      _segment, _acc ->
        {:halt, {:error, :malformed_scalable_topic_update}}
    end)
  end

  defp reconcile_segments(state, epoch, segments) do
    metadata = %{epoch: epoch, desired_segment_count: length(segments)}

    case span(:reconciliation, state, metadata, fn -> Root.reconcile_segments(state.topology, segments, state.config) end) do
      {:ok, outcome} = result ->
        summary =
          "epoch=#{epoch}, segments=#{outcome.segment_count}, added_segments=#{inspect(outcome.added_segments)}, " <>
            "removed_segments=#{inspect(outcome.removed_segments)}"

        log_reconciliation(state, outcome.added_segments != [] or outcome.removed_segments != [], summary)
        result

      {:error, _reason} = error ->
        error
    end
  end

  defp resolve_metadata(state) do
    span(:discovery, state, %{}, fn -> do_resolve_metadata(state) end)
  end

  defp do_resolve_metadata(state) do
    case state.resolver.(state.topic, client: state.client) do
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

    case span(:reconciliation, state, %{desired_partition_count: desired}, fn ->
           reconcile_topology(state, desired)
         end) do
      {:ok, outcome} = result ->
        summary = "partitions=#{outcome.partition_count}, added_partitions=#{inspect(outcome.added_partitions)}"
        log_reconciliation(state, outcome.added_partitions != [], summary)
        result

      {:error, _reason} = error ->
        error
    end
  end

  defp log_reconciliation(state, changed?, summary) do
    cond do
      state.status == :initializing -> Logger.info("Topology for #{state.topic} is ready: #{summary}")
      changed? -> Logger.info("Topology reconciliation for #{state.topic} changed topology: #{summary}")
      true -> Logger.debug("Topology reconciliation for #{state.topic} completed: #{summary}")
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

  defp ready(%{scalable?: true} = state, _outcome) do
    {:noreply, %{state | status: {:ready, {:scalable, state.session.epoch}}, discovery_backoff: 0}}
  end

  defp ready(state, outcome) do
    state = %{
      state
      | status: status(outcome.partition_count),
        desired: outcome.partition_count,
        discovery_backoff: 0
    }

    {:noreply, schedule_discovery(state)}
  end

  defp schedule_discovery(%{desired: 0} = state), do: state
  defp schedule_discovery(%{discovery_interval: false} = state), do: state

  defp schedule_discovery(state) do
    Process.send_after(self(), :discover, state.discovery_interval)
    state
  end

  defp span(event, state, metadata, fun) do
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

  defp status(0), do: {:ready, :non_partitioned}
  defp status(partitions), do: {:ready, {:partitioned, partitions}}
end
