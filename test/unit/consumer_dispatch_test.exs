defmodule Pulsar.Consumer.DispatchTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer.Dispatch

  defmodule Callback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(:refuse, _context), do: {:error, :refused}
    def init(pid, context), do: {:ok, {pid, context}}

    def handle_message(_message, _state), do: {:ok, :handled}
    def handle_invalid_message(_message, _state), do: {:ok, :invalid}

    def handle_info(:timeout, state), do: {:noreply, state, 1_000}
    def handle_info(:stop, state), do: {:stop, :normal, state}
    def handle_info(:continue, state), do: {:noreply, state, {:continue, :from_info}}
    def handle_call(:ask, _from, state), do: {:reply, :answer, state}
    def handle_call(:continue, _from, state), do: {:reply, :ok, state, {:continue, :from_call}}
    def handle_cast(:tell, _state), do: {:noreply, :told}
    def handle_cast(:continue, state), do: {:noreply, state, {:continue, :from_cast}}
    def became_active(_state), do: {:ok, :active}
    def reached_end_of_topic(state), do: {:noreply, state, {:continue, :from_notify}}

    def handle_continue(:again, state), do: {:noreply, state, {:continue, :again}}
    def handle_continue(:stop, state), do: {:stop, :normal, state}

    def handle_continue(term, {pid, context}) do
      send(pid, {:continued, term})
      {:noreply, {pid, context}}
    end

    def terminate(:raise, _state), do: raise("cleanup failed")
    def terminate(reason, {pid, _context}), do: send(pid, {:terminated, reason})
  end

  defp worker(fields \\ []) do
    Map.merge(
      %{
        callback_module: Callback,
        callback_state: nil,
        ready: false,
        topic: "persistent://public/default/orders",
        base_topic: "persistent://public/default/orders",
        partition: nil,
        segment: nil,
        subscription_name: "orders",
        subscription_type: :shared,
        consumer_name: "orders-1"
      },
      Map.new(fields)
    )
  end

  defp ready, do: worker(ready: true, callback_state: {self(), %{}})

  test "init/2 gives the callback its context and marks the worker ready" do
    assert {:ok, %{ready: true, callback_state: {_pid, context}}} = Dispatch.init(worker(), self())
    assert context.subscription_name == "orders"
    assert context.consumer_name == "orders-1"
    assert {:error, :refused} = Dispatch.init(worker(), :refuse)
  end

  test "nothing reaches a callback before its init/2 has run" do
    state = worker()
    assert {:noreply, ^state} = Dispatch.handle_info(:stop, state)
    assert {:noreply, ^state} = Dispatch.handle_cast(:tell, state)
    assert {:noreply, ^state} = Dispatch.notify(state, :became_active)
    assert {:reply, {:error, :not_ready}, ^state} = Dispatch.handle_call(:ask, self(), state)
    assert ^state = Dispatch.terminate(:shutdown, state)
  end

  test "folds the callback's results back into the worker" do
    assert {:noreply, %{callback_state: {_pid, _context}}, 1_000} = Dispatch.handle_info(:timeout, ready())
    assert {:stop, :normal, _state} = Dispatch.handle_info(:stop, ready())
    assert {:reply, :answer, _state} = Dispatch.handle_call(:ask, self(), ready())
    assert {:noreply, %{callback_state: :told}} = Dispatch.handle_cast(:tell, ready())
    assert {:noreply, %{callback_state: :active}} = Dispatch.notify(ready(), :became_active)
  end

  test "wraps a continuation the callback returns so the worker hands it back to the callback" do
    assert {:noreply, _state, {:continue, {:callback, :from_info}}} = Dispatch.handle_info(:continue, ready())

    assert {:reply, :ok, _state, {:continue, {:callback, :from_call}}} =
             Dispatch.handle_call(:continue, self(), ready())

    assert {:noreply, _state, {:continue, {:callback, :from_cast}}} = Dispatch.handle_cast(:continue, ready())
    assert {:noreply, _state, {:continue, {:callback, :from_notify}}} = Dispatch.notify(ready(), :reached_end_of_topic)
  end

  test "hands a continuation to the callback's handle_continue/2, wrapping one it returns again" do
    state = ready()

    assert {:noreply, ^state} = Dispatch.continue(:later, state)
    assert_received {:continued, :later}

    assert {:noreply, ^state, {:continue, {:callback, :again}}} = Dispatch.continue(:again, state)
    assert {:stop, :normal, _state} = Dispatch.continue(:stop, state)
  end

  test "hands invalid messages to their own callback" do
    assert {:ok, :handled} = Dispatch.message(ready(), %Pulsar.Message{payload: "ok"})
    assert {:ok, :invalid} = Dispatch.message(ready(), %Pulsar.Message{validation_error: :checksum_mismatch})
  end

  test "runs terminate/2 once, and logs a callback that raises in it" do
    assert %{ready: false} = state = Dispatch.terminate(:shutdown, ready())
    assert_received {:terminated, :shutdown}
    Dispatch.terminate(:shutdown, state)
    refute_received {:terminated, :shutdown}

    assert capture_log(fn -> assert %{ready: false} = Dispatch.terminate(:raise, ready()) end) =~
             "Error in callback terminate function"
  end
end
