defmodule Pulsar.ConsumerTest do
  use ExUnit.Case, async: true

  alias Pulsar.Consumer
  alias Pulsar.Protocol.Binary.Pulsar.Proto.MessageIdData

  @message_id %MessageIdData{ledgerId: 1, entryId: 1}

  describe "start/4" do
    test "rejects the removed consumer count option before accessing a client" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options.*:consumer_count/, fn ->
        Consumer.start(
          "persistent://public/default/removed-count",
          "removed-count",
          Pulsar.Test.Support.DummyConsumer,
          client: :consumer_validation_missing_client,
          consumer_count: 2
        )
      end
    end
  end

  describe "await_ready/2" do
    test "reports a missing named consumer after the wait" do
      assert Consumer.await_ready(:missing, client: :consumer_missing_client, timeout: 0) ==
               {:error, :not_found}
    end

    test "reports a stale consumer pid" do
      assert Consumer.await_ready(dead_pid(), timeout: 25) == {:error, :not_found}
    end

    test "validates its options" do
      assert_raise NimbleOptions.ValidationError, fn ->
        Consumer.await_ready(:consumer, timeout: :soon)
      end
    end
  end

  describe "manual acknowledgement" do
    test "rejects a malformed id before calling the worker, wherever it is in the list" do
      invalid = [
        nil,
        :invalid,
        %{@message_id | entryId: nil},
        %{@message_id | ledgerId: -1},
        %{@message_id | entryId: -1},
        %{@message_id | entryId: 0x1_0000_0000_0000_0000},
        %{@message_id | partition: 0x8000_0000},
        %{@message_id | batch_index: 0},
        %{@message_id | batch_index: 2, batch_size: 2},
        %{@message_id | batch_index: 0, batch_size: 2, ack_set: [0b10]},
        %{@message_id | batch_index: 0, batch_size: 1, ack_set: [0]},
        %{@message_id | batch_index: -2},
        %{@message_id | batch_size: 0x7FFF_FFFF, batch_index: 0},
        %{@message_id | first_chunk_message_id: %{@message_id | ledgerId: -1}},
        %{@message_id | first_chunk_message_id: %{@message_id | batch_index: 2, batch_size: 2}},
        Map.put(@message_id, :__pb_extensions__, %{invalid: true}),
        %{@message_id | __unknown_fields__: [:invalid]},
        %{@message_id | __unknown_fields__: [{2, 0, 99}]},
        %{@message_id | __unknown_fields__: [{0, 0, 1}]},
        %{@message_id | __unknown_fields__: [{-1, 0, 1}]},
        %{@message_id | __unknown_fields__: [{0x2000_0000, 0, 1}]},
        %{@message_id | first_chunk_message_id: %{@message_id | __unknown_fields__: [{1, 0, 9}]}},
        %{@message_id | ack_set: [0x8000_0000_0000_0000]},
        Map.delete(@message_id, :ack_set)
      ]

      for call <- [&Consumer.ack/2, &Consumer.nack/2], id <- invalid do
        assert call.(self(), id) == {:error, :invalid_message_id}
        assert call.(self(), [@message_id, id]) == {:error, :invalid_message_id}
        assert call.(self(), [id, @message_id]) == {:error, :invalid_message_id}
      end
    end

    test "rejects an improper list without submitting its prefix" do
      assert Consumer.ack(self(), [@message_id | :bad_tail]) == {:error, :invalid_message_id}
      assert Consumer.nack(self(), [@message_id | :bad_tail]) == {:error, :invalid_message_id}
    end

    test "rejects inconsistent batch sizes for the same entry" do
      first = %{@message_id | batch_index: 0, batch_size: 3}
      second = %{@message_id | batch_index: 1, batch_size: 2}

      assert Consumer.ack(self(), [first, second]) == {:error, :invalid_message_id}
      assert Consumer.nack(self(), [second, first]) == {:error, :invalid_message_id}
      assert Consumer.ack(self(), [@message_id, first]) == {:error, :invalid_message_id}
      assert Consumer.nack(self(), [first, @message_id]) == {:error, :invalid_message_id}
    end

    test "passes valid ids to the worker in one call" do
      worker = self()
      batch = %{@message_id | batch_index: 0, batch_size: 1}
      mask = %{@message_id | batch_index: 63, batch_size: 64, ack_set: [-1]}
      chunks = [@message_id, %{@message_id | entryId: 2, first_chunk_message_id: @message_id}]
      extended = %{@message_id | __unknown_fields__: [{99, 0, 1}, {0x1FFF_FFFF, 0, 1}]}

      for {op, call} <- [ack: &Consumer.ack/2, nack: &Consumer.nack/2], ids <- [[], batch, mask, chunks, extended] do
        task = Task.async(fn -> call.(worker, ids) end)
        expected = List.wrap(ids)
        assert_receive {:"$gen_call", from, {^op, ^expected}}
        GenServer.reply(from, :ok)
        assert Task.await(task) == :ok
      end
    end

    test "returns an error for a stale worker pid" do
      worker = dead_pid()

      assert Consumer.ack(worker, @message_id) == {:error, :noproc}
      assert Consumer.nack(worker, @message_id) == {:error, :noproc}
    end

    test "returns the exit reason when the worker exits before replying" do
      for {acknowledge, reason} <- [
            {&Consumer.ack/2, :normal},
            {&Consumer.ack/2, {:shutdown, :finished}},
            {&Consumer.nack/2, :broker_crashed}
          ] do
        worker =
          spawn(fn ->
            receive do
              {:"$gen_call", _from, _request} -> exit(reason)
            end
          end)

        assert acknowledge.(worker, [@message_id]) == {:error, reason}
      end
    end

    test "returns an error when the worker does not reply before the call times out" do
      worker = start_supervised!({Agent, fn -> nil end})
      :ok = :sys.suspend(worker)

      calls = [
        Task.async(fn -> Consumer.ack(worker, @message_id) end),
        Task.async(fn -> Consumer.nack(worker, @message_id) end)
      ]

      assert Task.await_many(calls, 10_000) == [{:error, :timeout}, {:error, :timeout}]
    end

    test "preserves the calling_self exit for calls from the worker itself" do
      assert {:calling_self, _call} = catch_exit(Consumer.ack(self(), @message_id))
      assert {:calling_self, _call} = catch_exit(Consumer.nack(self(), @message_id))
    end
  end

  describe "topic/1" do
    test "returns not found for a stale worker pid" do
      consumer = dead_pid()

      assert Consumer.topic(consumer) == {:error, :not_found}
    end

    test "rejects a supervisor pid without calling it" do
      supervisor = supervisor_pid()

      assert Consumer.topic(supervisor) == {:error, :not_found}
      assert Process.alive?(supervisor)
    end
  end

  describe "send_flow/3" do
    test "reports a missing name consistently with stop/2" do
      opts = [client: :consumer_missing_client]

      assert Consumer.send_flow(:missing, 1, opts) == {:error, :not_found}
      assert Consumer.stop(:missing, opts) == {:error, :not_found}
    end

    test "requires a permit count the broker accepts for pids and names" do
      for permits <- [0, 2_147_483_648] do
        assert_raise FunctionClauseError, fn -> Consumer.send_flow(self(), permits) end
        assert_raise FunctionClauseError, fn -> Consumer.send_flow(:consumer, permits) end
      end
    end

    test "returns an error for a stale worker pid" do
      assert {:error, _reason} = Consumer.send_flow(dead_pid(), 1)
    end

    test "rejects a supervisor pid without calling it" do
      supervisor = supervisor_pid()

      assert Consumer.send_flow(supervisor, 1) == {:error, :not_found}
      assert Process.alive?(supervisor)
    end
  end

  describe "stop/2" do
    test "rejects a worker pid without stopping it" do
      worker = start_supervised!({Agent, fn -> :worker end})

      assert Consumer.stop(worker) == {:error, :not_found}
      assert Process.alive?(worker)
    end

    test "returns not found for a stale pid" do
      assert Consumer.stop(dead_pid()) == {:error, :not_found}
    end
  end

  defp dead_pid do
    pid = spawn(fn -> :ok end)
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}
    pid
  end

  defp supervisor_pid do
    start_supervised!(%{
      id: :supervisor,
      start: {Supervisor, :start_link, [[], [strategy: :one_for_one]]},
      type: :supervisor
    })
  end
end
