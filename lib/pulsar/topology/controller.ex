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
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topic
  alias Pulsar.Topology
  alias Pulsar.Topology.Resolver
  alias Pulsar.Topology.Root

  require Logger

  # How long to wait before looking again for a stream worker its supervisor is restarting.
  @restart_recheck 100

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
      producer: producer_state(config, topic),
      create_if_missing: Keyword.get(opts, :force_create_topic, true),
      layout_timeout: Keyword.get(controller_opts, :layout_timeout, @layout_timeout),
      session: nil,
      status: :initializing,
      desired: nil,
      discovery_backoff: 0
    }

    {:ok, state, {:continue, :discover}}
  end

  # A producer on a scalable topic keeps a worker on each active segment, and tells its router
  # the layout. The router is monitored, so that one restarting is told again.
  defp producer_state(%{kind: :producers}, topic) do
    if Topic.scalable?(topic), do: %{layout: nil, epoch: nil, router: nil}
  end

  defp producer_state(_config, _topic), do: nil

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
        watched: %{}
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

  # A stream worker its supervisor restarts waits to be told its status, and one that stopped
  # was completed by its callback. Either way the tree now says what the segment needs.
  def handle_info({:DOWN, _ref, :process, pid, _reason}, %{stream: %{watched: watched}} = state)
      when is_map_key(watched, pid) do
    reconcile_assignment(update_in(state.stream.watched, &Map.delete(&1, pid)))
  end

  def handle_info({:segment_released, pid}, %{stream: %{watched: watched}} = state) when is_map_key(watched, pid) do
    {{monitor, child_id, _status}, watched} = Map.pop!(watched, pid)
    Process.demonitor(monitor, [:flush])
    :ok = Root.remove_segment(state.topology, child_id)
    reconcile_assignment(put_in(state.stream.watched, watched))
  end

  # From a worker this controller has already removed.
  def handle_info({:segment_released, _pid}, state), do: {:noreply, state}

  def handle_info(:reconcile_assignment, state), do: reconcile_assignment(state)

  # The router has finished with a sealed segment: its worker handed back what it held.
  def handle_info({:segment_retired, key}, %{producer: %{layout: layout}} = state) when is_map(layout) do
    with %{^key => {child_id, _supervisor}} <- Root.producer_segments(state.topology),
         false <- active?(layout, key) do
      :ok = Root.remove_segment(state.topology, child_id)
    end

    {:noreply, producer_status(state)}
  end

  def handle_info({:DOWN, monitor, :process, _router, _reason}, %{producer: %{router: {_pid, monitor}}} = state) do
    Process.send_after(self(), :push_layout, @restart_recheck)
    {:noreply, put_in(state.producer.router, nil)}
  end

  def handle_info(:push_layout, state), do: {:noreply, push_layout(state)}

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

  # A session can deliver its first snapshot after a newer update, as Pulsar 5.0.1's watch does.
  # A producer routes by the layout it applied last, so an older one from the same session would
  # send keys back to a segment already sealed. A topic created again starts its epochs over, but
  # each of its segments was created after every segment the producer knows. A new session starts
  # from whatever it is sent.
  defp apply_update(
         %{producer: %{layout: layout}, session: %{epoch: previous}} = state,
         %Binary.CommandScalableTopicUpdate{error: nil, dag: %Binary.ScalableTopicDAG{epoch: epoch} = dag} = update
       )
       when is_map(layout) and is_integer(previous) and is_integer(epoch) and epoch < previous do
    if recreated?(dag, layout) do
      apply_update(put_in(state.session.epoch, nil), update)
    else
      {:noreply, state}
    end
  end

  defp apply_update(
         %{producer: producer} = state,
         %Binary.CommandScalableTopicUpdate{error: nil, dag: %Binary.ScalableTopicDAG{} = dag} = update
       )
       when not is_nil(producer) do
    case producer_layout(dag, update.resolved_topic_name || state.topic) do
      {:ok, layout} ->
        Process.cancel_timer(state.session.timer)
        state = %{state | session: %{state.session | epoch: dag.epoch}, discovery_backoff: 0}
        reconcile_producer_segments(%{state | producer: %{state.producer | layout: layout, epoch: dag.epoch}})

      {:error, reason} ->
        fail_discovery(state, :layout, reason)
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

  # The controller holds no handoff state of its own: the assignment, the tree and the workers'
  # replies decide everything, so a restarted controller carries on where its predecessor was.
  defp reconcile_assignment(%{stream: %{assignment: nil}} = state), do: {:noreply, state}

  defp reconcile_assignment(state) do
    # A segment waits for its previous worker to release it, whatever mode either is in. The
    # tree is swept again once what was missing has been added, to tell the new workers.
    state = sweep(state)
    present = MapSet.new(Root.stream_segments(state.topology), fn {{id, _topic, _ranges}, _child} -> id end)

    additions =
      for {{id, _topic, _ranges}, segment} <- state.stream.assignment, not MapSet.member?(present, id), do: segment

    case Root.add_stream_segments(state.topology, additions, state.config) do
      {:ok, []} -> {:noreply, ready(state)}
      {:ok, _added} -> {:noreply, state |> sweep() |> ready()}
      {:error, reason} -> fail_discovery(state, :layout, reason)
    end
  end

  # One snapshot of the tree decides each segment. A worker that stops after it was taken is
  # watched by then, so its exit starts another sweep.
  defp sweep(state) do
    segments =
      for {key, {child_id, supervisor}} <- Root.stream_segments(state.topology),
          do: {key, child_id, Topology.partition_worker(supervisor)}

    # A worker its supervisor is restarting is told once it runs.
    if Enum.any?(segments, &match?({_key, _child_id, :restarting}, &1)) do
      Process.send_after(self(), :reconcile_assignment, @restart_recheck)
    end

    Enum.reduce(segments, state, &sweep_segment/2)
  end

  # A stopped worker holds no subscription. One its callback completed stays stopped while its
  # segment is assigned in the same mode; a new mode is a new assignment, as a split segment's
  # successors are.
  defp sweep_segment({key, child_id, :undefined}, state) do
    if !Map.has_key?(state.stream.assignment, key), do: :ok = Root.remove_segment(state.topology, child_id)
    state
  end

  # A live worker is told whether its segment is assigned in the mode it was started in, once
  # each time that changes.
  defp sweep_segment({key, child_id, worker}, state) when is_pid(worker) do
    status = if Map.has_key?(state.stream.assignment, key), do: :assigned, else: :revoked

    case state.stream.watched do
      %{^worker => {_monitor, _child_id, ^status}} ->
        state

      watched ->
        send(worker, {:segment_assignment, status, self()})

        monitor =
          case watched do
            %{^worker => {monitor, _child_id, _status}} -> monitor
            _unwatched -> Process.monitor(worker)
          end

        put_in(state.stream.watched[worker], {monitor, child_id, status})
    end
  end

  defp sweep_segment({_key, _child_id, :restarting}, state), do: state

  defp ready(state) do
    segments = state.topology |> Root.stream_segments() |> Map.keys() |> MapSet.new()
    ready? = segments == MapSet.new(Map.keys(state.stream.assignment))
    %{state | status: if(ready?, do: {:ready, :stream}, else: :initializing)}
  end

  defp producer_layout(dag, parent) do
    Enum.reduce_while(dag.segments, {:ok, %{}}, fn
      %Binary.SegmentInfoProto{segment_id: id, hash_start: first, hash_end: last, created_at_ms: created_at} = segment,
      {:ok, layout}
      when is_integer(id) and is_integer(first) and is_integer(last) ->
        entry = %{
          id: id,
          created_at: created_at,
          topic: segment.legacy_topic_name || Topic.segment(parent, first, last, id),
          hash_range: {first, last},
          active?: segment.state == :ACTIVE
        }

        {:cont, {:ok, Map.put(layout, {id, created_at}, entry)}}

      _segment, _layout ->
        {:halt, {:error, :malformed_scalable_topic_update}}
    end)
  end

  # Starts a worker for each active segment that has none, then tells the router the layout. In
  # that order, so that the router can route to every active segment once it hears of it. A
  # segment is known by its id and creation time, since a topic deleted and created again numbers
  # its segments from zero.
  defp reconcile_producer_segments(%{producer: %{layout: nil}} = state), do: {:noreply, state}

  defp reconcile_producer_segments(state) do
    existing = Root.producer_segments(state.topology)

    additions =
      for {key, %{active?: true} = segment} <- state.producer.layout, not Map.has_key?(existing, key), do: segment

    case Root.add_producer_segments(state.topology, additions, state.config) do
      {:ok, _added} -> {:noreply, state |> push_layout() |> producer_status()}
      {:error, reason} -> fail_discovery(state, :layout, reason)
    end
  end

  # The router learns the active segments, and every other segment still in the tree: sealed, or
  # gone from the layout, as when the watch was away while the broker sealed and then dropped it.
  # The router tells each of those to hand back, and the controller removes it once it has.
  defp push_layout(%{producer: %{layout: nil}} = state), do: state

  defp push_layout(state) do
    layout = state.producer.layout
    {active, retiring} = state.topology |> Root.producer_segments() |> Map.split_with(&active?(layout, elem(&1, 0)))
    active = Map.new(active, fn {key, {_child_id, supervisor}} -> {key, {layout[key].hash_range, supervisor}} end)
    retiring = Map.new(retiring, fn {key, {_child_id, supervisor}} -> {key, supervisor} end)

    case watch_router(state) do
      {:ok, router, state} ->
        send(router, {:layout, self(), active, retiring})
        state

      :restarting ->
        Process.send_after(self(), :push_layout, @restart_recheck)
        state
    end
  end

  defp watch_router(%{producer: %{router: {router, _monitor}}} = state), do: {:ok, router, state}

  defp watch_router(state) do
    case Root.router(state.topology) do
      router when is_pid(router) -> {:ok, router, put_in(state.producer.router, {router, Process.monitor(router)})}
      _restarting -> :restarting
    end
  end

  defp active?(layout, key), do: match?(%{active?: true}, Map.get(layout, key))

  defp recreated?(dag, layout) do
    known = for {_key, %{created_at: created_at}} <- layout, is_integer(created_at), do: created_at

    case {known, Enum.map(dag.segments, & &1.created_at_ms)} do
      {[_ | _], [_ | _] = created} -> Enum.all?(created, &(is_integer(&1) and &1 > Enum.max(known)))
      _unknown -> false
    end
  end

  defp producer_status(state) do
    present = state.topology |> Root.producer_segments() |> Map.keys() |> MapSet.new()
    active = for {id, %{active?: true}} <- state.producer.layout, into: MapSet.new(), do: id
    ready? = MapSet.subset?(active, present) and MapSet.size(active) > 0

    %{state | status: if(ready?, do: {:ready, {:scalable, state.producer.epoch}}, else: :initializing)}
  end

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
