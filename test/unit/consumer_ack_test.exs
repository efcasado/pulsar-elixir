defmodule Pulsar.Consumer.AckTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Ack
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  doctest Ack

  describe "record_ack/2" do
    test "counts messages from different entries independently" do
      {ackable, _ack} = Ack.record_ack(Ack.new(), [batch_id(0, 2), batch_id(0, 2, entry: 43)])

      assert ackable == []
    end

    test "treats a batch of one as a plain message" do
      assert {[_id], ack} = Ack.record_ack(Ack.new(), [batch_id(0, 1)])
      assert ack.acked == %{}
    end
  end

  describe "record_ack/2 with batch index acks, several messages of an entry in one call" do
    setup do: %{ack: Ack.new(batch_index_ack_enabled: true)}

    test "sends the entry once, with every message the call acked", %{ack: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(0, 3), batch_id(2, 3)])

      assert {acked.entryId, acked.ack_set} == {42, [0b010]}
    end

    test "sends each entry the call acks once", %{ack: ack} do
      {acked, _ack} = Ack.record_ack(ack, [batch_id(0, 3, entry: 43), batch_id(0, 3), batch_id(1, 3, entry: 43)])

      assert acked |> Enum.map(&{&1.entryId, &1.ack_set}) |> Enum.sort() == [{42, [0b110]}, {43, [0b100]}]
    end

    test "sends an entry the call completes whole", %{ack: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(0, 3), batch_id(1, 3), batch_id(2, 3)])

      assert {acked.entryId, acked.batch_index, acked.ack_set} == {42, nil, []}
    end

    test "sends an entry whole even when the call acks one of its messages twice", %{ack: ack} do
      {[acked], ack} = Ack.record_ack(ack, [batch_id(0, 3), batch_id(1, 3), batch_id(2, 3), batch_id(0, 3)])

      assert {acked.entryId, acked.batch_index, acked.ack_set} == {42, nil, []}
      assert ack.acked == %{}
    end

    test "sends an entry whole when the call repeats an ack from an earlier one", %{ack: ack} do
      {[_acked], ack} = Ack.record_ack(ack, [batch_id(0, 3)])
      {[acked], ack} = Ack.record_ack(ack, [batch_id(1, 3), batch_id(2, 3), batch_id(0, 3)])

      assert {acked.entryId, acked.batch_index, acked.ack_set} == {42, nil, []}
      assert ack.acked == %{}
    end
  end

  describe "record_ack/2 when cumulative" do
    setup do: %{ack: Ack.new(ack_type: :cumulative)}

    test "sends only the furthest of the ids it is given", %{ack: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [id(41), id(43), id(42)])

      assert acked.entryId == 43
    end

    test "orders by ledger before entry, so a new ledger wins a lower entry id", %{ack: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [%{id(99) | ledgerId: 7}, %{id(1) | ledgerId: 8}])

      assert {acked.ledgerId, acked.entryId} == {8, 1}
    end

    test "counts nothing off, since one ack covers the messages before it", %{ack: ack} do
      {[_acked], ack} = Ack.record_ack(ack, [batch_id(0, 3)])

      assert ack.acked == %{}
    end

    test "sends nothing for an id the cursor has already passed", %{ack: ack} do
      {[_acked], ack} = Ack.record_ack(ack, [id(43)])

      assert {[], ^ack} = Ack.record_ack(ack, [id(42)])
      assert {[], ^ack} = Ack.record_ack(ack, [id(43)])
    end

    test "sends again once an id moves the cursor on", %{ack: ack} do
      {[_acked], ack} = Ack.record_ack(ack, [id(43)])
      {[acked], _ack} = Ack.record_ack(ack, [id(44)])

      assert acked.entryId == 44
    end

    test "has nothing to send for no ids at all", %{ack: ack} do
      assert {[], ^ack} = Ack.record_ack(ack, [])
    end
  end

  # Without batch-index acknowledgement, stopping part-way through a batch cannot move the
  # cursor into the entry. With it, the broker can retain the unread suffix in an ack set.
  describe "record_ack/2 when cumulative, stopping inside a batch" do
    setup do
      %{
        plain: Ack.new(ack_type: :cumulative),
        indexed: Ack.new(ack_type: :cumulative, batch_index_ack_enabled: true)
      }
    end

    test "goes no further than the entry before, rather than acknowledging the rest", %{plain: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(0, 3)])

      assert {acked.entryId, acked.batch_index, acked.ack_set} == {41, nil, []}
    end

    test "uses the before-ledger sentinel when the batch is the ledger's first entry", %{plain: ack} do
      message_id = batch_id(0, 3, entry: 0)

      {[acked], ack} = Ack.record_ack(ack, [message_id])

      assert acked.entryId == 0xFFFF_FFFF_FFFF_FFFF
      assert ack.cumulative_cursor == {7, -1, :whole}

      decoded = Binary.decode(Binary.MessageIdData, Binary.encode(Binary.MessageIdData, acked))
      assert decoded.entryId == 0xFFFF_FFFF_FFFF_FFFF
    end

    test "converts every id to a safe target before choosing the furthest one", %{plain: ack} do
      earlier_ledger = %{id(99) | ledgerId: 6}
      first_entry_of_later_ledger = %{batch_id(0, 3, entry: 0) | ledgerId: 7}

      {[acked], ack} = Ack.record_ack(ack, [earlier_ledger, first_entry_of_later_ledger])

      assert {acked.ledgerId, acked.entryId} == {7, 0xFFFF_FFFF_FFFF_FFFF}
      assert ack.cumulative_cursor == {7, -1, :whole}
    end

    test "stops at the requested batch index when batch index acking is on", %{indexed: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(0, 3)])

      assert {acked.entryId, acked.batch_index, acked.ack_set, acked.batch_size} ==
               {42, nil, [0b110], 3}
    end

    test "clears the whole prefix through the cumulative target", %{indexed: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(1, 4)])

      assert acked.ack_set == [0b1100]
    end

    test "preserves messages the broker reported as already acknowledged", %{indexed: ack} do
      message_id = %{batch_id(1, 4) | ack_set: [0b1011]}

      {[acked], _ack} = Ack.record_ack(ack, [message_id])

      assert acked.ack_set == [0b1000]
    end

    test "spans words when the cumulative target crosses a word boundary", %{indexed: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(64, 70)])

      assert acked.ack_set == [0, 0b111110]
    end

    test "acknowledges the entry whole once its last message is acked", %{plain: plain, indexed: indexed} do
      for ack <- [plain, indexed] do
        {[acked], _ack} = Ack.record_ack(ack, [batch_id(2, 3)])

        assert {acked.entryId, acked.batch_index, acked.ack_set} == {42, nil, []}
      end
    end

    test "moves on to the entry itself once the batch is complete", %{plain: ack} do
      {[before], ack} = Ack.record_ack(ack, [batch_id(0, 3)])
      {[], ack} = Ack.record_ack(ack, [batch_id(1, 3)])
      {[whole], _ack} = Ack.record_ack(ack, [batch_id(2, 3)])

      assert {before.entryId, whole.entryId} == {41, 42}
    end

    test "moves through batch indices before covering the entry", %{indexed: ack} do
      {[first], ack} = Ack.record_ack(ack, [batch_id(0, 3)])
      {[second], ack} = Ack.record_ack(ack, [batch_id(1, 3)])
      {[whole], _ack} = Ack.record_ack(ack, [batch_id(2, 3)])

      assert {first.entryId, first.ack_set} == {42, [0b110]}
      assert {second.entryId, second.ack_set} == {42, [0b100]}
      assert {whole.entryId, whole.ack_set} == {42, []}
    end

    test "stays put while the same message is acked again", %{plain: ack} do
      {[_acked], ack} = Ack.record_ack(ack, [batch_id(1, 3)])

      assert {[], ^ack} = Ack.record_ack(ack, [batch_id(1, 3)])
      assert {[], ^ack} = Ack.record_ack(ack, [batch_id(0, 3)])
    end

    test "treats a batch of one as a whole entry, since there is nothing to stop before", %{plain: ack} do
      {[acked], _ack} = Ack.record_ack(ack, [batch_id(0, 1)])

      assert {acked.entryId, acked.batch_index} == {42, nil}
    end
  end

  describe "entry_id/1" do
    test "leaves an id that names no batch untouched" do
      assert Ack.entry_id(id()) == id()
    end

    test "drops what an ack of the whole entry must not carry" do
      entry = Ack.entry_id(%{batch_id(2, 3) | ack_set: [0b101]})

      assert {entry.batch_index, entry.batch_size, entry.ack_set} == {nil, nil, []}
      assert {entry.ledgerId, entry.entryId} == {7, 42}
    end
  end

  describe "ack sets" do
    test "round trip through the wire encoding, including the sign bit" do
      for size <- [2, 63, 64, 65, 100, 129] do
        owed = Enum.take_every(0..(size - 1), 3)
        decoded = Ack.outstanding(encode(owed, size))

        for index <- 0..(size - 1) do
          assert Ack.deliverable?(decoded, index) == index in owed
        end
      end
    end

    test "writes a word with its top bit set as a negative int64" do
      # Bits 1..63 outstanding of a 64-message entry.
      assert [word] = encode(1..63, 64)
      assert word == -2
      assert word >= -0x8000_0000_0000_0000
    end

    test "survives a protobuf round trip, so the broker sees what was meant" do
      owed = [0, 63, 64, 99]

      message_id = %{id() | batch_index: nil, batch_size: 100, ack_set: encode(owed, 100)}
      decoded = Binary.decode(Binary.MessageIdData, Binary.encode(Binary.MessageIdData, message_id))

      assert Ack.outstanding(decoded.ack_set) == Ack.outstanding(encode(owed, 100))
      for index <- owed, do: assert(Ack.deliverable?(Ack.outstanding(decoded.ack_set), index))
    end

    test "treats every message as deliverable when the entry carries no set" do
      assert Ack.deliverable?(nil, 7)
    end
  end

  describe "record_nack/2" do
    test "collapses ids to their entry and drops what was counted off" do
      {[], ack} = Ack.record_ack(Ack.new(), [batch_id(0, 3)])
      ack = Ack.record_nack(ack, [batch_id(1, 3)])

      assert ack.acked == %{}
      assert {[%{batch_index: nil, entryId: 42}], ack} = Ack.take_nacked(ack)
      assert {[], _ack} = Ack.take_nacked(ack)
    end

    test "makes the redelivered entry answer for every message again" do
      {[], ack} = Ack.record_ack(Ack.new(), [batch_id(0, 3)])
      {[], ack} = Ack.record_ack(ack, [batch_id(1, 3)])

      ack = Ack.record_nack(ack, [batch_id(1, 3)])

      # Counting on from the first delivery would acknowledge the entry on the redelivery of
      # message 1, before message 2 had been dealt with.
      assert {[], ack} = Ack.record_ack(ack, [batch_id(0, 3)])
      assert {[], ack} = Ack.record_ack(ack, [batch_id(1, 3)])
      assert {[_entry], _ack} = Ack.record_ack(ack, [batch_id(2, 3)])
    end

    test "leaves entries the nacked ids do not belong to alone" do
      {[], ack} = Ack.record_ack(Ack.new(), [batch_id(0, 3)])

      ack = Ack.record_nack(ack, [batch_id(0, 3, entry: 43), id()])

      assert map_size(ack.acked) == 1
    end
  end

  ## Helpers

  # The set the broker would be sent once everything outside `owed` has been acked.
  defp encode(owed, size) do
    acked = Enum.reject(0..(size - 1), &(&1 in owed))

    {ids, _ack} =
      Enum.reduce(acked, {[], Ack.new(batch_index_ack_enabled: true)}, fn index, {ids, ack} ->
        {ackable, ack} = Ack.record_ack(ack, [batch_id(index, size)])
        {ids ++ ackable, ack}
      end)

    ids |> List.last() |> Map.fetch!(:ack_set)
  end

  defp id(entry \\ 42) do
    %Binary.MessageIdData{ledgerId: 7, entryId: entry, partition: -1, batch_index: nil}
  end

  defp batch_id(index, size, opts \\ []) do
    %{id(Keyword.get(opts, :entry, 42)) | batch_index: index, batch_size: size}
  end
end
