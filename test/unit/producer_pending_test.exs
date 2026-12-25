defmodule Pulsar.Producer.PendingTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Pending
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  describe "acknowledge/3" do
    test "completes an unchunked entry with the broker's message id" do
      pending = %{1 => entry([:a, :b]), 3 => entry([:c])}

      assert {:ok, %{callers: [:a, :b]}, message_id, rest} = Pending.acknowledge(pending, 1, id(10))
      assert message_id == id(10)
      assert Map.keys(rest) == [3]
    end

    test "completes a chunked message at its last receipt, with its ids in chunk order" do
      pending = Map.put(chunks("m", 1..3), 4, entry([:other]))

      assert {:incomplete, pending} = Pending.acknowledge(pending, 3, id(30))
      assert {:incomplete, pending} = Pending.acknowledge(pending, 1, id(10))
      assert {:ok, %{callers: ["m"]}, message_id, rest} = Pending.acknowledge(pending, 2, id(20))

      assert message_id == %{
               first_chunk_message_id: id(10),
               last_chunk_message_id: id(30),
               uuid: "m",
               num_chunks: 3
             }

      assert Map.keys(rest) == [4]
    end

    test "does not count a repeated receipt, or another message's chunks" do
      pending = Map.merge(chunks("m", 1..2), chunks("n", 3..4))

      assert {:incomplete, pending} = Pending.acknowledge(pending, 1, id(10))
      assert {:incomplete, pending} = Pending.acknowledge(pending, 3, id(30))
      assert {:incomplete, _pending} = Pending.acknowledge(pending, 1, id(10))
    end

    test "completes a message as deduplicated when a chunk was settled without a message id" do
      {[], pending} = Pending.settle_chunks(chunks("m", 1..2), 1)

      assert {:ok, _entry, :deduplicated, %{}} = Pending.acknowledge(pending, 2, id(20))
    end

    test "does not know a sequence id that was never kept" do
      assert Pending.acknowledge(%{1 => entry([:a])}, 2, id(10)) == :error
    end
  end

  describe "pop/2" do
    test "takes only the entry when it is not a chunk" do
      assert {:ok, [:a], rest} = Pending.pop(%{1 => entry([:a]), 2 => entry([:b])}, 1)
      assert Map.keys(rest) == [2]
    end

    test "takes the rest of a chunked message with it" do
      pending = Map.merge(chunks("m", 1..3), chunks("n", 4..5))

      assert {:ok, ["m"], rest} = Pending.pop(pending, 2)
      assert Map.keys(rest) == [4, 5]
      assert Pending.pop(rest, 1) == :error
    end
  end

  describe "settle_chunks/2" do
    test "names each message stored whole once, and keeps one stored in part" do
      pending = Map.merge(chunks("m", 1..3), chunks("n", 4..6))

      assert {[sequence_id], pending} = Pending.settle_chunks(pending, 4)
      assert sequence_id in 1..3
      assert pending |> Pending.unstored() |> Enum.map(&elem(&1, 0)) == [5, 6]
    end

    test "leaves an unchunked entry to be sent again" do
      assert {[], pending} = Pending.settle_chunks(%{1 => entry([:a])}, 1)
      assert [{1, _frame}] = Pending.unstored(pending)
    end

    test "keeps the message id of a chunk that was already acknowledged" do
      {:incomplete, pending} = Pending.acknowledge(chunks("m", 1..2), 1, id(10))
      {[], pending} = Pending.settle_chunks(pending, 1)

      assert {:ok, _entry, %{first_chunk_message_id: first}, %{}} = Pending.acknowledge(pending, 2, id(20))
      assert first == id(10)
    end
  end

  # Past 32 keys a map no longer iterates in key order.
  test "unstored/1 and due/2 go in the order the entries went out" do
    pending = Map.new(1..100, &{&1, entry([&1], taken_at: &1)})

    assert Pending.unstored(pending) == Enum.map(1..100, &{&1, "frame"})
    assert Pending.due(pending, 60) == Enum.to_list(1..60)
  end

  test "holding/2 finds a batch by any sequence id it spent" do
    pending = %{1 => entry([:a, :b, :c]), 4 => entry([:d])}

    assert Enum.map(0..5, &Pending.holding(pending, &1)) == [nil, 1, 1, 1, 4, nil]
  end

  test "oldest/1 is the earliest time an entry was taken" do
    assert Pending.oldest(%{1 => entry([:a], taken_at: 7), 2 => entry([:b], taken_at: 5)}) == 5
    assert Pending.oldest(%{}) == nil
  end

  test "callers/1 lists the caller of a chunked message once" do
    pending = Map.put(chunks("m", 1..3), 4, entry([:a, :b]))

    assert Enum.sort(Pending.callers(pending)) == [:a, :b, "m"]
  end

  defp entry(callers, fields \\ []), do: struct!(%Pending{callers: callers, taken_at: 0, frame: "frame"}, fields)

  defp chunks(uuid, sequence_ids) do
    count = Enum.count(sequence_ids)

    for {sequence_id, chunk_id} <- Enum.with_index(sequence_ids), into: %{} do
      chunk = %{uuid: uuid, chunk_id: chunk_id, num_chunks: count, total_chunk_msg_size: count}
      {sequence_id, entry([uuid], chunk: chunk)}
    end
  end

  defp id(entry_id), do: %Binary.MessageIdData{ledgerId: 1, entryId: entry_id}
end
