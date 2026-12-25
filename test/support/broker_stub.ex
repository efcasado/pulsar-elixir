defmodule Pulsar.Test.Support.BrokerStub do
  @moduledoc """
  Stands in for a broker connection. Answers the `:gen_statem.call` `Pulsar.Broker.publish_message/2`
  makes, and hands the frame to the test process so it can be decoded. Answers a lookup with `url/0`,
  a consumer's or producer's registration, and refuses a producer's create. Never answers a scalable session open, as a connection
  busy past the caller's timeout.
  """

  use GenServer

  import ExUnit.Callbacks, only: [start_supervised!: 1]

  alias Pulsar.Broker.Pool
  alias Pulsar.Client
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @url "pulsar://broker-stub:6650"

  @doc """
  Starts a stub that accepts everything. With options:

    * `:refuse` - the zero-based positions of the publishes it refuses
    * `:create` - the refusal it answers a producer's create with, which a test that registers sets
    * `:max_message_size` - the byte limit advertised by the broker
    * `:requests` - the answer to each other kind of request, by its command module
  """
  def start_link({notify_pid, opts}), do: GenServer.start_link(__MODULE__, {notify_pid, opts})
  def start_link(notify_pid), do: start_link({notify_pid, []})

  def url, do: @url

  @doc """
  Starts `client` with a stub as its one connection, so that a worker's lookup reaches it. Returns
  the stub.
  """
  def serve(client, notify_pid, opts) do
    registry = Client.broker_registry(client)
    start_supervised!({Registry, keys: :unique, name: registry})
    connection = Supervisor.child_spec({__MODULE__, {notify_pid, opts}}, id: {:connection, 0})
    pool_opts = [strategy: :one_for_one, name: {:via, Registry, {registry, @url}}]
    pool_spec = %{id: :pool, type: :supervisor, start: {Supervisor, :start_link, [[connection], pool_opts]}}
    [broker] = pool_spec |> start_supervised!() |> Pool.connections()
    broker
  end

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
  def init({notify_pid, opts}) do
    {:ok,
     %{
       notify_pid: notify_pid,
       refuse: Keyword.get(opts, :refuse, []),
       create: Keyword.get(opts, :create),
       requests: Keyword.get(opts, :requests, %{}),
       max_message_size: Keyword.get(opts, :max_message_size),
       attempts: 0,
       receipts: []
     }}
  end

  # A producer tells its broker to forget it when it leaves; the test hears of it. The receipts
  # still on their way find no producer then, and are dropped.
  @impl true
  def handle_cast({:forget_producer, _producer_id} = request, state) do
    send(state.notify_pid, {:broker_cast, request})
    {:noreply, %{state | receipts: []}}
  end

  def handle_cast(request, state) do
    send(state.notify_pid, {:broker_cast, request})
    {:noreply, state}
  end

  @impl true
  def handle_call(:get_max_message_size, _from, state), do: {:reply, state.max_message_size, state}

  def handle_call({:send_request, _request_id, frame}, from, state) do
    {:ok, command} = Protocol.decode(frame)
    answer(command, from, state)
  end

  def handle_call({:open_scalable_session, _owner, _id, _command, _deadline} = request, _from, state) do
    send(state.notify_pid, {:broker_call, request})
    {:noreply, state}
  end

  def handle_call({:register_consumer, _consumer_id, _pid}, _from, state), do: {:reply, :ok, state}

  def handle_call({:register_producer, producer_id, _pid}, _from, state) do
    send(state.notify_pid, {:broker_call, {:register_producer, producer_id}})
    {:reply, :ok, state}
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

  defp answer(%Binary.CommandLookupTopic{}, _from, state),
    do: {:reply, {:ok, %Binary.CommandLookupTopicResponse{response: :Connect, brokerServiceUrl: @url}}, state}

  defp answer(%Binary.CommandProducer{} = command, _from, %{create: {:error, _reason} = refusal} = state) do
    send(state.notify_pid, {:broker_request, command})
    {:reply, refusal, state}
  end

  defp answer(%module{} = command, _from, state) when is_map_key(state.requests, module) do
    send(state.notify_pid, {:broker_request, command})
    {:reply, Map.fetch!(state.requests, module), state}
  end

  # A request, such as the CloseProducer a sealed segment's producer sends; the test hears of it.
  # The receipts it holds reach the caller ahead of the answer, as a connection forwards those of a
  # producer's pending writes before the broker answers its close.
  defp answer(command, {caller, _tag}, state) do
    send(state.notify_pid, {:broker_request, command})
    for receipt <- Enum.reverse(state.receipts), do: send(caller, receipt)
    {:reply, {:ok, :sent}, %{state | receipts: []}}
  end

  # A receipt sent to it is one still on its way, held until the next request.
  @impl true
  def handle_info({:send_receipt, _receipt} = receipt, state),
    do: {:noreply, %{state | receipts: [receipt | state.receipts]}}
end
