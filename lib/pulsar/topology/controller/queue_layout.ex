defmodule Pulsar.Topology.Controller.QueueLayout do
  @moduledoc false

  # A queue consumer of a scalable topic consumes every segment in the layout, whatever its state:
  # a sealed one can hold messages the subscription has not read yet. A segment the broker drops
  # from the layout is removed.

  @behaviour Pulsar.Topology.Controller.Protocol

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Topic
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @impl true
  def init(state, _opts, _controller_opts), do: state

  @impl true
  def discover(state), do: Controller.watch_layout(state)

  # Every layout the broker pushes is applied, as the Java client does: applying one is
  # idempotent, and a layout repeated by the broker changes nothing.
  @impl true
  def handle_layout(state, dag, update) do
    with {:ok, segments} <- segments(dag, update.resolved_topic_name || state.topic),
         {:ok, outcome} <- reconcile_segments(state, dag.epoch, segments) do
      Process.cancel_timer(state.session.timer)
      ready(%{state | session: %{state.session | epoch: dag.epoch}}, outcome)
    else
      {:error, reason} -> Controller.fail_discovery(state, :layout, reason)
    end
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

  defp ready(state, _outcome) do
    {:noreply, %{state | status: {:ready, {:scalable, state.session.epoch}}, discovery_backoff: 0}}
  end
end
