defmodule Pulsar.Topology.Controller.ProducerLayout do
  @moduledoc false

  # A producer of a scalable topic keeps a worker on each active segment, and tells its router
  # the layout: see Pulsar.Producer.Router. A sealed segment is removed once the router reports
  # that its worker has handed back what it held. The router is monitored, so that one restarting
  # is told the layout again.

  @behaviour Pulsar.Topology.Controller.Protocol

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topic
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  require Logger

  @impl true
  def init(state, _opts, _controller_opts), do: Map.put(state, :producer, %{layout: nil, epoch: nil, router: nil})

  @impl true
  def discover(state), do: Controller.watch_layout(state)

  # A session can deliver its first snapshot after a newer update, as Pulsar 5.0.1's watch does,
  # and a topic created again starts its epochs over. A producer routes by the layout it applied
  # last, so it cannot tell a stale layout from a new topic's, and opens a new session instead:
  # its first layout is the topic as it is now.
  @impl true
  def handle_layout(%{session: %{epoch: previous}} = state, %Binary.ScalableTopicDAG{epoch: epoch}, _update)
      when is_integer(previous) and is_integer(epoch) and epoch < previous do
    Logger.debug("Layout epoch #{epoch} of #{state.topic} is older than #{previous}; watching it again")
    state |> Controller.drop_session() |> discover()
  end

  def handle_layout(state, dag, update) do
    case producer_layout(dag, update.resolved_topic_name || state.topic) do
      {:ok, layout} ->
        Process.cancel_timer(state.session.timer)
        state = %{state | session: %{state.session | epoch: dag.epoch}, discovery_backoff: 0}
        reconcile_producer_segments(%{state | producer: %{state.producer | layout: layout, epoch: dag.epoch}})

      {:error, reason} ->
        Controller.fail_discovery(state, :layout, reason)
    end
  end

  # The router has finished with a sealed segment: its worker handed back what it held.
  @impl true
  def handle_info({:segment_retired, key}, %{producer: %{layout: layout}} = state) when is_map(layout) do
    with %{^key => {child_id, _supervisor}} <- Root.producer_segments(state.topology),
         false <- active?(layout, key) do
      :ok = Root.remove_segment(state.topology, child_id)
    end

    {:noreply, producer_status(state)}
  end

  def handle_info({:DOWN, monitor, :process, _router, _reason}, %{producer: %{router: {_pid, monitor}}} = state) do
    Controller.recheck(:push_layout)
    {:noreply, put_in(state.producer.router, nil)}
  end

  def handle_info(:push_layout, state), do: {:noreply, push_layout(state)}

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
          entry_bucket_splits: segment.entry_bucket_splits,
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
      {:error, reason} -> Controller.fail_discovery(state, :layout, reason)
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
        Controller.recheck(:push_layout)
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

  defp producer_status(state) do
    present = state.topology |> Root.producer_segments() |> Map.keys() |> MapSet.new()
    active = for {id, %{active?: true}} <- state.producer.layout, into: MapSet.new(), do: id
    ready? = MapSet.subset?(active, present) and MapSet.size(active) > 0

    %{state | status: if(ready?, do: {:ready, {:scalable, state.producer.epoch}}, else: :initializing)}
  end
end
