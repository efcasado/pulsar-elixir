defmodule Pulsar.Consumer.AckBuffer do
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
    %__MODULE__{size: opts[:ack_buffer_size], interval: opts[:ack_flush_interval_ms], tag: make_ref()}
  end

  @spec eligible?(t() | nil, [Ack.message_id()]) :: boolean()
  def eligible?(nil, _), do: false
  def eligible?(_buffer, ids), do: Enum.all?(ids, &bufferable?/1)

  # Only the tracker can combine masks. An unindexed mask has no index to count off.
  defp bufferable?(%Binary.MessageIdData{first_chunk_message_id: nil} = id) do
    is_integer(id.ledgerId) and is_integer(id.entryId) and (id.ack_set == [] or id.batch_index >= 0)
  end

  defp bufferable?(_), do: false

  @spec add(t(), Ack.t(), [Ack.message_id()]) :: {Ack.t(), {[Ack.message_id()], t()}}
  def add(buffer, %Ack{ack_type: :individual} = ack, ids) do
    {pending, ack} = Ack.record_individual(ack, ids, buffer.pending)
    {ack, maybe_flush(%{buffer | pending: pending}, map_size(pending))}
  end

  def add(buffer, %Ack{ack_type: :cumulative} = ack, ids) do
    case Ack.record_ack(ack, ids) do
      {[], ack} ->
        {ack, {[], buffer}}

      {[target], ack} ->
        count = count_entries(buffer.pending, target)
        {ack, maybe_flush(%{buffer | pending: {count, target}}, count)}
    end
  end

  # Ack only returns advancing cursors, so only the last entry can repeat.
  defp count_entries({count, previous}, target) do
    if Ack.entry_key(previous) == Ack.entry_key(target), do: count, else: count + 1
  end

  defp count_entries(%{}, _target), do: 1

  defp maybe_flush(buffer, 0), do: {[], buffer}
  defp maybe_flush(buffer, count) when count >= buffer.size, do: take(buffer)

  defp maybe_flush(buffer, _count) do
    timer = buffer.timer || :erlang.start_timer(buffer.interval, self(), {:flush_acks, buffer.tag})
    {[], %{buffer | timer: timer}}
  end

  @spec expire(t(), reference()) :: {[Ack.message_id()], t()}
  def expire(%{timer: timer} = buffer, timer), do: drain(buffer)
  def expire(buffer, _stale), do: {[], buffer}

  @spec take(t() | nil) :: {[Ack.message_id()], t() | nil}
  def take(nil), do: {[], nil}

  def take(buffer) do
    if buffer.timer, do: Process.cancel_timer(buffer.timer)
    drain(buffer)
  end

  defp drain(buffer) do
    ids =
      case buffer.pending do
        {_count, target} -> [target]
        entries -> Map.values(entries)
      end

    {ids, %{buffer | pending: %{}, timer: nil}}
  end
end
