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
          pending: %{optional(Ack.entry_key()) => Ack.message_id()}
        }

  @spec new(keyword()) :: t() | nil
  def new(opts) do
    if opts[:ack_grouping] && opts[:ack_type] == :individual do
      %__MODULE__{size: opts[:ack_group_size], interval: opts[:ack_group_interval_ms], tag: make_ref()}
    end
  end

  # Check the original ids because the ledger strips the batch index on completion.
  @spec eligible?(t() | nil, [Ack.message_id()]) :: boolean()
  def eligible?(nil, _), do: false

  def eligible?(_group, original) do
    Enum.all?(original, &match?(%Binary.MessageIdData{batch_index: -1, ack_set: []}, &1))
  end

  @spec add(t(), [Ack.message_id()]) :: {:immediate, [Ack.message_id()]} | {[Ack.message_id()], t()}
  def add(group, ids) when length(ids) >= group.size, do: {:immediate, ids}

  def add(group, ids) do
    case put_ids(group.pending, ids) do
      pending when map_size(pending) < group.size ->
        {[], buffer(group, pending)}

      pending when map_size(pending) == group.size ->
        take(%{group | pending: pending})

      _overflow_or_conflict ->
        # Keep each manual list intact, even when it conflicts with a pending id.
        {ready, group} = take(group)
        {ready, buffer(group, put_ids(%{}, ids))}
    end
  end

  defp put_ids(pending, []), do: pending

  defp put_ids(pending, [id | rest]) do
    key = Ack.entry_key(id)

    case pending do
      %{^key => ^id} -> put_ids(pending, rest)
      %{^key => _} -> :conflict
      _ -> put_ids(Map.put(pending, key, id), rest)
    end
  end

  defp buffer(group, pending) do
    timer = group.timer || :erlang.start_timer(group.interval, self(), {:flush_acks, group.tag})
    %{group | pending: pending, timer: timer}
  end

  @spec expire(t(), reference()) :: {[Ack.message_id()], t()}
  def expire(%{timer: timer} = group, timer), do: drain(group)
  def expire(group, _stale), do: {[], group}

  @spec take(t() | nil) :: {[Ack.message_id()], t() | nil}
  def take(nil), do: {[], nil}
  def take(%{timer: nil} = group), do: {[], group}

  def take(%{timer: timer} = group) do
    Process.cancel_timer(timer)
    drain(group)
  end

  defp drain(group) do
    {Map.values(group.pending), %{group | pending: %{}, timer: nil}}
  end
end
