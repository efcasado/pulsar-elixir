defmodule Pulsar.Consumer.AckGroup do
  @moduledoc false

  alias Pulsar.Consumer.Ack
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  defstruct [:size, :interval, :tag, :timer, pending: %{}]

  @type t :: %__MODULE__{
          size: pos_integer(),
          interval: pos_integer(),
          tag: reference(),
          timer: reference() | nil,
          pending: Ack.entries() | {pos_integer(), Ack.message_id()}
        }

  @spec new(keyword()) :: t()
  def new(opts) do
    %__MODULE__{size: opts[:ack_group_size], interval: opts[:ack_group_interval_ms], tag: make_ref()}
  end

  @spec eligible?(t() | nil, [Ack.message_id()]) :: boolean()
  def eligible?(nil, _), do: false
  def eligible?(_group, ids), do: Enum.all?(ids, &groupable?/1)

  # Only the tracker can combine masks. An unindexed mask has no index to count off.
  defp groupable?(%Binary.MessageIdData{first_chunk_message_id: nil} = id) do
    is_integer(id.ledgerId) and is_integer(id.entryId) and (id.ack_set == [] or id.batch_index >= 0)
  end

  defp groupable?(_), do: false

  @spec add(t(), Ack.t(), [Ack.message_id()]) :: {Ack.t(), {[Ack.message_id()], t()}}
  def add(group, %Ack{ack_type: :individual} = ack, ids) do
    {pending, ack} = Ack.record_individual(ack, ids, group.pending)
    {ack, buffer(%{group | pending: pending}, map_size(pending))}
  end

  def add(group, %Ack{ack_type: :cumulative} = ack, ids) do
    case Ack.record_ack(ack, ids) do
      {[], ack} ->
        {ack, {[], group}}

      {[target], ack} ->
        count = count_entries(group.pending, target)
        {ack, buffer(%{group | pending: {count, target}}, count)}
    end
  end

  # Ack only returns advancing cursors, so only the last entry can repeat.
  defp count_entries({count, previous}, target) do
    if Ack.entry_key(previous) == Ack.entry_key(target), do: count, else: count + 1
  end

  defp count_entries(%{}, _target), do: 1

  defp buffer(group, 0), do: {[], group}
  defp buffer(group, count) when count >= group.size, do: take(group)

  defp buffer(group, _count) do
    timer = group.timer || :erlang.start_timer(group.interval, self(), {:flush_acks, group.tag})
    {[], %{group | timer: timer}}
  end

  @spec expire(t(), reference()) :: {[Ack.message_id()], t()}
  def expire(%{timer: timer} = group, timer), do: drain(group)
  def expire(group, _stale), do: {[], group}

  @spec take(t() | nil) :: {[Ack.message_id()], t() | nil}
  def take(nil), do: {[], nil}

  def take(group) do
    if group.timer, do: Process.cancel_timer(group.timer)
    drain(group)
  end

  defp drain(group) do
    ids =
      case group.pending do
        {_count, target} -> [target]
        entries -> Map.values(entries)
      end

    {ids, %{group | pending: %{}, timer: nil}}
  end
end
