defmodule Pulsar.Topology.Controller.StreamConsumer do
  @moduledoc false

  # A stream consumer of a scalable topic follows the assignments of the topic's controller
  # broker. Its first layout names that broker, where it registers, and the assignments pushed
  # there decide which segments it holds and in which mode. It tells each segment's worker whether
  # its segment is assigned, and removes a worker once it reports its segment released.

  @behaviour Pulsar.Topology.Controller.Strategy

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topology
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Resolver
  alias Pulsar.Topology.Root

  @impl true
  def init(state, opts, controller_opts) do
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

    stream = %{
      wire_name: wire_name,
      subscribe: Keyword.get(controller_opts, :subscriber, &Resolver.subscribe_scalable_topic/4),
      assignment: nil,
      # The layout epoch of the assignment, kept with it while its session is reopened.
      epoch: nil,
      watched: %{}
    }

    %{state | stream: stream}
  end

  @impl true
  def discover(state), do: Controller.watch_layout(state)

  # The layout only says where the topic's controller broker is. The watch gives way to a
  # registration there, whose session carries the assignments.
  @impl true
  def handle_layout(state, dag, update) do
    lookup_broker = state.session.broker
    state = Controller.drop_session(state)

    command = %Binary.CommandScalableTopicSubscribe{
      topic: update.resolved_topic_name || state.topic,
      subscription: Keyword.fetch!(state.config.opts, :subscription_name),
      consumer_name: state.stream.wire_name,
      consumer_type: :STREAM
    }

    case subscribe(state, dag, lookup_broker, command) do
      {:ok, broker, id} -> {:noreply, %{state | session: Controller.session(state, broker, id, :assignment)}}
      {:error, reason} -> Controller.retry_or_fail(state, :watch, reason)
    end
  end

  defp subscribe(state, dag, lookup_broker, command) do
    url = dag.controller_broker_url_tls || dag.controller_broker_url
    state.stream.subscribe.(url, lookup_broker, command, state.client)
  catch
    kind, reason -> {:error, {:resolver_failed, kind, reason}}
  end

  @impl true
  def handle_info(
        {:scalable_assignment, broker, id, assignment},
        %{session: %{broker: broker, id: id, kind: :assignment}} = state
      ) do
    apply_assignment(state, assignment)
  end

  def handle_info({:scalable_assignment, _broker, _id, _assignment}, state), do: {:noreply, state}

  # A stream worker its supervisor restarts waits to be told its status, and one that stopped
  # was completed by its callback. Either way the tree now says what the segment needs.
  def handle_info({:DOWN, _ref, :process, pid, _reason}, %{stream: %{watched: watched}} = state)
      when is_map_key(watched, pid) do
    reconcile_assignment(update_in(state.stream.watched, &Map.delete(&1, pid)))
  end

  def handle_info({:segment_released, pid}, %{stream: %{watched: watched}} = state) when is_map_key(watched, pid) do
    {{monitor, child_id, _status}, watched} = Map.pop!(watched, pid)
    Process.demonitor(monitor, [:flush])
    Controller.remove_segment(state, child_id)
    reconcile_assignment(put_in(state.stream.watched, watched))
  end

  # From a worker this controller has already removed.
  def handle_info({:segment_released, _pid}, state), do: {:noreply, state}

  # The broker leaves the session of a deleted topic open but sends it nothing more, not even once
  # the topic is created again, so only a new session finds its segments. The backoff of the
  # reporting workers paces the new sessions.
  def handle_info({:segment_gone, pid}, %{session: %{kind: :assignment, epoch: epoch}} = state) when is_integer(epoch) do
    case state.stream.watched do
      %{^pid => {_monitor, _child_id, :assigned}} -> state |> Controller.drop_session() |> discover()
      _watched -> {:noreply, state}
    end
  end

  def handle_info({:segment_gone, _pid}, state), do: {:noreply, state}

  def handle_info(:reconcile_assignment, state), do: reconcile_assignment(state)
  def handle_info(message, state), do: Controller.unexpected(message, state)

  defp apply_assignment(state, %Binary.CommandScalableTopicSubscribeResponse{error: error, message: message})
       when not is_nil(error) do
    state
    |> Controller.drop_session()
    |> Controller.retry_or_fail(:watch, {:scalable_topic_subscribe_failed, {error, message}})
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
    # The assignment has no creation times. The exact URI identifies the segment and the
    # declared bucket ranges identify the broker subscription we can keep for it.
    assignment =
      Map.new(segments, fn segment ->
        ranges = Enum.sort_by(segment.bucket_ranges, &{&1.start, &1.end})

        {{segment.segment_id, segment.segment_topic, ranges},
         %{id: segment.segment_id, topic: segment.segment_topic, bucket_ranges: ranges}}
      end)

    state = Controller.layout_applied(state, epoch)
    reconcile_assignment(%{state | stream: %{state.stream | assignment: assignment, epoch: epoch}})
  end

  defp apply_assignment(state, _assignment), do: Controller.fail_discovery(state, :layout, :malformed_scalable_assignment)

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

    metadata = %{epoch: state.stream.epoch, desired_segment_count: map_size(state.stream.assignment)}

    case Controller.add_segments(state, metadata, additions) do
      {:ok, %{added_segments: []}} -> {:noreply, ready(state)}
      {:ok, _outcome} -> {:noreply, state |> sweep() |> ready()}
      {:error, reason} -> Controller.fail_discovery(state, :layout, reason)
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
      Controller.recheck(:reconcile_assignment)
    end

    Enum.reduce(segments, state, &sweep_segment/2)
  end

  # A stopped worker holds no subscription. One its callback completed stays stopped while its
  # segment is assigned in the same mode; a new mode is a new assignment, as a split segment's
  # successors are.
  defp sweep_segment({key, child_id, :undefined}, state) do
    if !Map.has_key?(state.stream.assignment, key), do: Controller.remove_segment(state, child_id)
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
end
