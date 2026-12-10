defmodule Pulsar.Topology.Controller.ScalableProducer do
  @moduledoc false

  # A scalable producer keeps a worker on each active segment, and tells its router the layout:
  # see Pulsar.Producer.Router. A sealed segment is removed once the router reports that its
  # worker has handed back what it held. The router is monitored, so that one restarting is told
  # the layout again.

  @behaviour Pulsar.Topology.Controller.Strategy

  alias Pulsar.Topic
  alias Pulsar.Topology
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @impl true
  def init(state, _opts, _controller_opts), do: %{state | producer: %{layout: nil, router: nil}}

  @impl true
  def discover(state), do: Controller.watch_layout(state)

  @impl true
  def handle_layout(state, dag, update) do
    case Controller.segments(state, dag, update) do
      {:ok, segments} ->
        state = Controller.layout_applied(state, dag.epoch)
        state = put_in(state.producer.layout, Map.new(segments, &{{&1.id, &1.created_at}, &1}))
        reconcile_layout_segments(state, dag.epoch)

      {:error, reason} ->
        Controller.fail_discovery(state, :layout, reason)
    end
  end

  # The router has finished with a sealed segment: its worker handed back what it held.
  @impl true
  def handle_info({:segment_retired, key}, %{producer: %{layout: layout}} = state) when is_map(layout) do
    with %{^key => {child_id, _supervisor}} <- Root.layout_segments(state.topology),
         false <- active?(layout, key) do
      Controller.remove_segment(state, child_id)
    end

    {:noreply, producer_status(state)}
  end

  def handle_info({:DOWN, monitor, :process, _router, _reason}, %{producer: %{router: {_pid, monitor}}} = state) do
    Controller.recheck(:push_layout)
    {:noreply, put_in(state.producer.router, nil)}
  end

  def handle_info(:push_layout, state), do: {:noreply, push_layout(state)}
  def handle_info(message, state), do: Controller.unexpected(message, state)

  # Starts a worker for each active segment that has none, then tells the router the layout. In
  # that order, so that the router can route to every active segment once it hears of it.
  defp reconcile_layout_segments(state, epoch) do
    existing = Root.layout_segments(state.topology)
    active = for {key, %{active?: true} = segment} <- state.producer.layout, do: {key, segment}
    additions = for {key, segment} <- active, not Map.has_key?(existing, key), do: segment

    case Controller.add_segments(state, %{epoch: epoch, desired_segment_count: length(active)}, additions) do
      {:ok, _outcome} -> {:noreply, state |> push_layout() |> producer_status()}
      {:error, reason} -> Controller.fail_discovery(state, :layout, reason)
    end
  end

  # The router learns the active segments, and every other segment still in the tree: sealed, or
  # gone from the layout, as when the watch was away while the broker sealed and then dropped it.
  # The router tells each of those to hand back, and the controller removes it once it has.
  defp push_layout(%{producer: %{layout: nil}} = state), do: state

  defp push_layout(state) do
    layout = state.producer.layout
    {active, retiring} = state.topology |> Root.layout_segments() |> Map.split_with(&active?(layout, elem(&1, 0)))
    active = Map.new(active, fn {key, {_child_id, supervisor}} -> {key, {range(layout[key]), supervisor}} end)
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
    case Topology.router(state.topology) do
      router when is_pid(router) -> {:ok, router, put_in(state.producer.router, {router, Process.monitor(router)})}
      _restarting -> :restarting
    end
  end

  # The range the broker gives a regular topic's partition does not say which keys it holds: the
  # router picks a partition by the partition count, as a classic producer does.
  defp range(%{id: id, topic: topic} = segment) do
    if Topic.segment?(topic), do: segment.hash_range, else: {:partition, id}
  end

  defp active?(layout, key), do: match?(%{active?: true}, Map.get(layout, key))

  defp producer_status(state) do
    present = state.topology |> Root.layout_segments() |> Map.keys() |> MapSet.new()
    active = for {id, %{active?: true}} <- state.producer.layout, into: MapSet.new(), do: id
    ready? = MapSet.subset?(active, present) and MapSet.size(active) > 0

    %{state | status: if(ready?, do: {:ready, :scalable}, else: :initializing)}
  end
end
