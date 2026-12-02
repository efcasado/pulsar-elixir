defmodule Pulsar.Topology.Controller.QueueLayout do
  @moduledoc false

  # A queue consumer of a scalable topic consumes every segment in the layout, whatever its state:
  # a sealed one can hold messages the subscription has not read yet. A segment the broker drops
  # from the layout, once its retention has passed and no subscription has anything left in it,
  # is removed.

  @behaviour Pulsar.Topology.Controller.Protocol

  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @impl true
  def init(state, _opts, _controller_opts), do: state

  @impl true
  def discover(state), do: Controller.watch_layout(state)

  # Applying a layout is idempotent: one the broker repeats changes nothing.
  @impl true
  def handle_layout(state, dag, update) do
    with {:ok, segments} <- Controller.segments(state, dag, update),
         {:ok, _outcome} <- reconcile_segments(state, dag.epoch, segments) do
      state = Controller.layout_applied(state, dag.epoch)
      {:noreply, %{state | status: {:ready, :scalable}}}
    else
      {:error, reason} -> Controller.fail_discovery(state, :layout, reason)
    end
  end

  defp reconcile_segments(state, epoch, segments) do
    metadata = %{epoch: epoch, desired_segment_count: length(segments)}

    case Controller.span(:reconciliation, state, metadata, fn ->
           Root.reconcile_segments(state.topology, segments, state.config)
         end) do
      {:ok, outcome} = result ->
        summary =
          "epoch=#{epoch}, segments=#{outcome.segment_count}, added_segments=#{inspect(outcome.added_segments)}, " <>
            "removed_segments=#{inspect(outcome.removed_segments)}"

        Controller.log_reconciliation(state, outcome.added_segments != [] or outcome.removed_segments != [], summary)
        result

      {:error, _reason} = error ->
        error
    end
  end
end
