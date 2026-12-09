defmodule Pulsar.Test.Support.BrokerStub do
  @moduledoc """
  Answers the `:gen_statem.call` `Pulsar.Broker.publish_message/2` makes, and hands the frame to
  the test process so it can be decoded. Never answers a scalable session open, as a connection busy
  past the caller's timeout.
  """

  use GenServer

  alias Pulsar.Protocol

  @doc """
  Starts a stub that accepts everything, or one that refuses the publishes whose zero-based
  position is in `refuse`.
  """
  def start_link({notify_pid, refuse}), do: GenServer.start_link(__MODULE__, {notify_pid, refuse})
  def start_link(notify_pid), do: start_link({notify_pid, []})

  @doc """
  Every frame published so far, decoded, oldest first.
  """
  def published(acc \\ []) do
    receive do
      {:published, frame} ->
        {:ok, {command, metadata, payload, _broker_metadata}} = Protocol.decode(frame)
        published([%{command: command, metadata: metadata, payload: payload} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  @impl true
  def init({notify_pid, refuse}), do: {:ok, %{notify_pid: notify_pid, refuse: refuse, attempts: 0, receipts: []}}

  # A producer tells its broker to forget it when it leaves; the test hears of it.
  @impl true
  def handle_cast(request, state) do
    send(state.notify_pid, {:broker_cast, request})
    {:noreply, state}
  end

  # A request, such as the CloseProducer a sealed segment's producer sends; the test hears of it.
  # The receipts it holds reach the caller ahead of the answer, as a connection forwards those of a
  # producer's pending writes before the broker answers its close.
  @impl true
  def handle_call({:send_request, command}, {caller, _tag}, state) do
    send(state.notify_pid, {:broker_request, command})
    for receipt <- Enum.reverse(state.receipts), do: send(caller, receipt)
    {:reply, {:ok, :sent}, %{state | receipts: []}}
  end

  def handle_call({:open_scalable_session, _owner, _id, _command, _deadline} = request, _from, state) do
    send(state.notify_pid, {:broker_call, request})
    {:noreply, state}
  end

  def handle_call({:publish_message, frame}, _from, %{attempts: attempt} = state) do
    state = %{state | attempts: attempt + 1}

    if attempt in state.refuse do
      {:reply, {:error, :message_too_large}, state}
    else
      send(state.notify_pid, {:published, frame})
      {:reply, :ok, state}
    end
  end

  # A receipt sent to it is one still on its way, held until the next request.
  @impl true
  def handle_info({:send_receipt, _receipt} = receipt, state),
    do: {:noreply, %{state | receipts: [receipt | state.receipts]}}
end
