defmodule Pulsar.Producer.WriteTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [writes: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  setup do
    broker = start_supervised!({BrokerStub, self()})
    %{broker: broker, state: ProducerState.new(broker, client: :no_such_client)}
  end

  test "sends already waiting for the producer go out in one write, in order", %{state: state} do
    state |> queue("a") |> queue("b") |> queue("c") |> write()

    assert [["a", "b", "c"]] = payloads()
  end

  test "each write takes only what was queued since the last", %{state: state} do
    state |> queue("a") |> write() |> queue("b") |> write()

    assert [["a"], ["b"]] = payloads()
  end

  test "a pending frame does not retain a large binary behind a small payload", %{state: state} do
    payload = binary_part(:binary.copy("x", 4_000_000), 100, 1024)
    assert :binary.referenced_byte_size(payload) == 4_000_000

    for opts <- [[], [batch_enabled: true, batch_size: 1], [chunking_enabled: true, max_message_size: 512]] do
      pending = state |> struct!(opts) |> queue(payload) |> write()
      assert map_size(pending.pending_frames) > 0

      for {_id, entry} <- pending.pending_frames, part <- List.flatten([entry.frame]), is_binary(part) do
        assert :binary.referenced_byte_size(part) < 4_000_000
      end
    end
  end

  test "a large amount goes out without waiting for the rest of the mailbox", %{state: state} do
    large = String.duplicate("x", 600_000)
    state = state |> queue(large) |> queue(large)
    assert [[^large, ^large]] = payloads()

    write(state)
    assert [] == payloads()
  end

  test "a message too large for the broker is refused, and leaves its sequence id for the next", ctx do
    from = {_pid, ref} = {self(), make_ref()}
    state = %{ctx.state | broker_max_message_size: 200, max_pending_messages: 1}

    {:noreply, state} =
      Worker.handle_cast(
        {:send_message, String.duplicate("x", 300), ProducerState.metadata(state, String.duplicate("x", 300)), from},
        state
      )

    state |> queue("small") |> write()

    assert_received {^ref, {:error, :message_too_large}}
    assert [[%{payload: "small", metadata: %{sequence_id: 1}}]] = writes()
  end

  test "the broker's limit includes the whole frame, including its length prefix", %{state: state} do
    payload = :binary.copy("x", 1024)
    state |> queue(payload) |> write()
    assert_received {:published, [frame]}
    limit = byte_size(IO.iodata_to_binary(frame))

    %{state | broker_max_message_size: limit} |> queue(payload) |> write()
    assert [[^payload]] = payloads()

    %{state | broker_max_message_size: limit - 1} |> queue(payload) |> write()
    assert_received {_ref, {:error, :message_too_large}}
    assert [] == payloads()
  end

  test "a send that ran out of time before it was written is not sent", %{state: state} do
    {:noreply, state} = Worker.handle_info(:expire_sends, %{queue(state, "late") | send_timeout: 0})
    %{state | send_timeout: 30_000} |> queue("in time") |> write()

    assert [["in time"]] = payloads()
  end

  test "flushing a batch writes the individual payloads without joining them", %{state: state} do
    %{state | batch_enabled: true, batch_size: 2} |> queue("first") |> queue("second")

    assert_received {:published, [[_header, [_first, "first", _second, "second"]]]}
  end

  test "what was not written when the connection went down is sent once", %{state: state, broker: broker} do
    state = state |> queue("a") |> queue("b")

    {:noreply, state, {:continue, :register_producer}} =
      Worker.handle_info({:EXIT, broker, :broker_disconnected}, state)

    {:noreply, state, _continue} = Worker.handle_continue({:registered, true}, %{state | broker_pid: broker})
    write(state)

    assert [["a", "b"]] = payloads()
  end

  test "what the connection refused to write is sent once the producer registers again", %{state: state, broker: broker} do
    refusing = refusing_a_write()
    state = %{state | broker_pid: refusing} |> queue("a") |> write()

    {:noreply, state, {:continue, :register_producer}} =
      Worker.handle_info({:EXIT, refusing, :broker_disconnected}, state)

    {:noreply, state, _continue} = Worker.handle_continue({:registered, true}, %{state | broker_pid: broker})
    state |> queue("b") |> write()

    assert_received :refused
    assert [["a", "b"]] = payloads()
  end

  test "what was not written when the segment was sealed is dropped, even if the close times out", ctx do
    state = queue(%{ctx.state | segment: 0, broker_pid: never_answering_a_close()}, "a")

    {:noreply, state} = Worker.handle_info({:segment_sealed, self()}, state)
    write(%{state | broker_pid: ctx.broker})

    assert_received {:segment_sealed, _router}
    assert [] == payloads()
  end

  test "a batch being filled when the segment was sealed is not written, even if the close times out", ctx do
    state = %{ctx.state | segment: 0, batch_enabled: true, broker_pid: never_answering_a_close()}

    {:noreply, state} = Worker.handle_info({:segment_sealed, self()}, queue(state, "a"))
    {:noreply, _state} = Worker.handle_info(:flush_batch, %{state | broker_pid: ctx.broker})

    assert [] == payloads()
  end

  test "a producer that stops writes what it had taken", %{state: state} do
    Worker.terminate(:shutdown, queue(state, "a"))

    assert [["a"]] = payloads()
  end

  defp refusing_a_write do
    test = self()

    spawn(fn ->
      receive do
        {:"$gen_call", from, {:publish, _producer_id, _frames}} ->
          send(test, :refused)
          GenServer.reply(from, {:error, :disconnected})
      end
    end)
  end

  # Its exit reads to the caller as a call that timed out, without the wait.
  defp never_answering_a_close do
    spawn(fn ->
      receive do
        {:"$gen_call", _from, {:send_request, _id, _close}} -> exit(:timeout)
      end
    end)
  end

  # Without the write, which the worker does on a message to itself.
  defp queue(state, payload) do
    {:noreply, state} =
      Worker.handle_cast({:send_message, payload, ProducerState.metadata(state, payload), {self(), make_ref()}}, state)

    state
  end

  defp write(state) do
    {:noreply, state} = ProducerState.written({:noreply, state})
    state
  end

  defp payloads, do: Enum.map(writes(), fn frames -> Enum.map(frames, & &1.payload) end)
end
