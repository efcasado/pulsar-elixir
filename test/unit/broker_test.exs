defmodule Pulsar.BrokerTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Broker
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.Delivery

  defmodule TokenAuth do
    @moduledoc false
    def auth_method_name(_opts), do: "token"
    def auth_data(opts), do: Keyword.get(opts, :token, "default-token")
  end

  test "reports the completed handshake with its connection identity and advertised limit" do
    event = [:pulsar, :connection, :connected]
    handler = make_ref()
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward_telemetry/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    broker = %Broker{name: "localhost:6650#2", connection_slot: 2}
    command = %Proto.CommandConnected{server_version: "test", protocol_version: 21, max_message_size: 5_242_880}

    assert {:keep_state, updated} = Broker.connected(:internal, {:command, command}, broker)
    assert updated.max_message_size == 5_242_880

    assert_received {:telemetry, ^event, measurements, metadata}
    assert measurements == %{count: 1}
    assert metadata == %{broker: "localhost:6650#2", connection_slot: 2, max_message_size: 5_242_880}
  end

  def forward_telemetry(event, measurements, metadata, test_pid),
    do: send(test_pid, {:telemetry, event, measurements, metadata})

  test "uses the scheme's default port when the broker URL omits it" do
    for {url, port, socket_module} <- [
          {"pulsar://localhost", 6650, :gen_tcp},
          {"pulsar+ssl://localhost", 6651, :ssl}
        ] do
      name = "localhost:#{port}#2"

      assert {:ok, :disconnected,
              %Broker{
                name: ^name,
                connection_slot: 2,
                host: "localhost",
                port: ^port,
                socket_module: ^socket_module
              }, [{:next_event, :internal, :connect}]} =
               Broker.init(url: url, connection_slot: 2)
    end
  end

  test "only buffers data from the current socket" do
    broker = %Broker{
      socket: :current_socket,
      buffer: <<>>,
      max_frame_size: 1_024
    }

    fragment = <<0, 0, 0>>

    assert {:keep_state, %Broker{buffer: buffer}, []} =
             Broker.connected(:info, {:tcp, :current_socket, fragment}, broker)

    assert buffered(buffer) == fragment

    assert :keep_state_and_data =
             Broker.connected(:info, {:tcp, :stale_socket, fragment}, broker)
  end

  test "hands a corrupt message frame to the consumer it names, for the consumer to decode" do
    command = %Proto.CommandMessage{consumer_id: 1, message_id: %Proto.MessageIdData{ledgerId: 1, entryId: 1}}
    {^command, rest} = Delivery.corrupt(command, String.duplicate("x", 100))
    <<_total_size::32, size::32, encoded::bytes-size(size)>> = Protocol.encode(command)
    frame = <<4 + size + byte_size(rest)::32, size::32, encoded::binary, rest::binary>>
    # The next frame's length prefix, so the packet holds more than this frame.
    packet = frame <> <<0, 0, 0, 99>>

    broker = %Broker{
      socket: :socket,
      buffer: <<>>,
      max_frame_size: 1_024,
      registrations: %{1 => {:consumer, self(), make_ref()}}
    }

    assert {:keep_state, broker, [{:next_event, :internal, event}]} =
             Broker.connected(:info, {:tcp, :socket, packet}, broker)

    assert :keep_state_and_data = Broker.connected(:internal, event, broker)
    assert_received {:broker_message, {^command, ^rest = delivered}}
    # A small delivery is copied, so a slow consumer's mailbox does not keep the packet alive.
    assert :binary.referenced_byte_size(delivered) == byte_size(rest)
  end

  test "a queued delivery does not retain a large split frame for another consumer" do
    command = %Proto.CommandMessage{consumer_id: 1, message_id: %Proto.MessageIdData{ledgerId: 1, entryId: 1}}
    metadata = %Proto.MessageMetadata{producer_name: "p", sequence_id: 1, publish_time: 1}

    large =
      IO.iodata_to_binary(
        Protocol.encode(
          %{command | consumer_id: 2},
          Proto.MessageMetadata.encode(metadata),
          :binary.copy("x", 1_000_000)
        )
      )

    properties = for i <- 1..10, do: %Proto.KeyValue{key: "k#{i}", value: String.duplicate("x", 48)}

    small =
      IO.iodata_to_binary(
        Protocol.encode(command, Proto.MessageMetadata.encode(%{metadata | properties: properties}), "hi")
      )

    <<head::binary-size(1_000_000), tail::binary>> = large
    assert {:ok, [], buffer} = Protocol.decode_stream(<<>>, head)
    assert {:ok, [_large, delivery], _empty} = Protocol.decode_stream(buffer, tail <> small)

    broker = %Broker{registrations: %{1 => {:consumer, self(), make_ref()}}}
    assert :keep_state_and_data = Broker.connected(:internal, {:command, delivery}, broker)
    assert_received {:broker_message, {^command, rest}}
    assert :binary.referenced_byte_size(rest) == byte_size(rest)
  end

  test "drops a half-read frame when the connection goes" do
    {client, _server} = socket_pair()

    broker = %Broker{
      socket: client,
      socket_module: :gen_tcp,
      # four bytes claiming a 99-byte frame that never arrived
      buffer: {<<0, 0, 0, 99>>, [], 4},
      prev_backoff: 0,
      requests: %{},
      max_frame_size: 5_000_000
    }

    assert {:keep_state, cleared, _actions} = Broker.disconnected(:enter, :connected, broker)
    assert buffered(cleared.buffer) == <<>>

    # Were the stale prefix still there, it would be read as the head of the next
    # frame and desynchronise everything after it.
    ping = Protocol.encode(%Proto.CommandPing{})
    reconnected = %{cleared | socket: :new_socket}

    assert {:keep_state, _broker, actions} = Broker.connected(:info, {:tcp, :new_socket, ping}, reconnected)
    assert [{:next_event, :internal, {:command, %Proto.CommandPing{}}}] = actions
  end

  test "hands a producer the receipts that follow one another in one message, in order with the rest" do
    message_id = %Proto.MessageIdData{ledgerId: 1, entryId: 2}
    receipt = &%Proto.CommandSendReceipt{producer_id: &1, sequence_id: &2, message_id: message_id}
    error = %Proto.CommandSendError{producer_id: 1, sequence_id: 3, error: :PersistenceError, message: "failed"}
    commands = [receipt.(1, 1), receipt.(1, 2), error, receipt.(1, 4), receipt.(2, 1), receipt.(1, 5)]
    read = commands |> Enum.map(&Protocol.encode/1) |> IO.iodata_to_binary()

    connection = self()
    other = spawn_link(fn -> receive(do: (message -> send(connection, {:other, message}))) end)
    registrations = %{1 => {:producer, self(), make_ref()}, 2 => {:producer, other, make_ref()}}
    broker = %Broker{socket: :socket, registrations: registrations}

    assert {:keep_state, broker, events} = Broker.connected(:info, {:tcp, :socket, read}, broker)
    for {:next_event, :internal, event} <- events, do: Broker.connected(:internal, event, broker)

    assert_receive {:other, {:send_receipts, others}}
    assert others == [receipt.(2, 1)]

    assert Process.info(self(), :messages) ==
             {:messages,
              [
                {:send_receipts, [receipt.(1, 1), receipt.(1, 2)]},
                {:send_error, error, connection},
                {:send_receipts, [receipt.(1, 4)]},
                {:send_receipts, [receipt.(1, 5)]}
              ]}
  end

  test "writes a frame it is given as it is" do
    {client, server} = socket_pair()
    frame = Protocol.encode(%Proto.CommandAck{consumer_id: 1, ack_type: :Individual, message_id: []})

    assert :keep_state_and_data =
             Broker.connected(:cast, {:send_frame, frame}, %Broker{socket_module: :gen_tcp, socket: client})

    assert {:ok, ^frame} = :gen_tcp.recv(server, byte_size(frame), 1_000)
  end

  test "logs a frame it cannot write and keeps the connection" do
    {client, _server} = socket_pair()
    :ok = :gen_tcp.close(client)
    broker = %Broker{socket_module: :gen_tcp, socket: client}

    log = capture_log(fn -> assert :keep_state_and_data = Broker.connected(:cast, {:send_frame, <<0>>}, broker) end)
    assert log =~ "Failed to send frame"
  end

  test "a connection killed during producer creation propagates the exit" do
    connection =
      spawn(fn ->
        receive do
          {:"$gen_call", _from, {:send_request, _id, _frame}} -> Process.exit(self(), :kill)
        end
      end)

    command = %Proto.CommandProducer{topic: "persistent://public/default/orders", producer_id: 1}
    reason = catch_exit(Broker.send_request(connection, command))
    assert {:killed, _call} = reason
    refute Pulsar.Backoff.retryable?({:resolver_failed, :exit, reason})
  end

  test "answers a request by the id its sender wrote into it" do
    {client, server} = socket_pair()
    test = self()
    task = Task.async(fn -> Broker.send_request(test, %Proto.CommandSeek{consumer_id: 1}) end)

    assert_receive {:"$gen_call", from, {:send_request, request_id, frame} = request}
    assert {:ok, %Proto.CommandSeek{request_id: ^request_id}} = Protocol.decode(frame)

    broker = %Broker{socket_module: :gen_tcp, socket: client}
    assert {:keep_state, broker} = Broker.connected({:call, from}, request, broker)
    assert {:ok, ^frame} = :gen_tcp.recv(server, byte_size(frame), 1_000)

    success = %Proto.CommandSuccess{request_id: request_id}
    assert {:keep_state, %Broker{requests: requests}} = Broker.connected(:internal, {:command, success}, broker)
    assert requests == %{}
    assert Task.await(task) == {:ok, success}
  end

  test "answers a request it cannot write with the socket's error and does not wait for a reply" do
    {client, _server} = socket_pair()
    :ok = :gen_tcp.close(client)
    broker = %Broker{socket_module: :gen_tcp, socket: client}

    assert {:keep_state_and_data, [{:reply, :from, {:error, :closed}}]} =
             Broker.connected({:call, :from}, {:send_request, 7, <<0>>}, broker)
  end

  test "leaves a command that cannot be encoded with its sender" do
    flow = %Proto.CommandFlow{consumer_id: 1, messagePermits: 4_294_967_296}
    seek = %Proto.CommandSeek{consumer_id: 1, message_publish_time: -1}

    assert {:error, %Protobuf.EncodeError{}} = Broker.send_command(self(), flow)
    assert {:error, %Protobuf.EncodeError{}} = Broker.send_request(self(), seek)

    ack = %Proto.CommandAck{
      consumer_id: 1,
      ack_type: :Individual,
      message_id: [%Proto.MessageIdData{ledgerId: -1, entryId: 0}]
    }

    assert {:error, %Protobuf.EncodeError{}} = Broker.send_ack_with_receipt(self(), ack)
    refute_received {_ref, {:error, _reason}}
    refute_received {:"$gen_cast", _request}
  end

  test "takes a socket it cannot write to as a lost connection" do
    {client, _server} = socket_pair()
    :ok = :gen_tcp.close(client)
    registrations = %{7 => {:producer, self(), make_ref()}}
    broker = %Broker{socket_module: :gen_tcp, socket: client, registrations: registrations}

    assert {:next_state, :disconnected, ^broker, [{:reply, :from, {:error, :disconnected}}]} =
             Broker.connected({:call, :from}, {:publish, 7, [<<0>>]}, broker)
  end

  test "writes nothing for a producer that has not registered since it reconnected" do
    # A producer outlives its connection's state, trapping the exit it is sent.
    producer =
      spawn(fn ->
        Process.flag(:trap_exit, true)
        Process.sleep(:infinity)
      end)

    {lost, _server} = socket_pair()
    registrations = %{7 => {:producer, producer, Process.monitor(producer)}}
    broker = %Broker{socket_module: :gen_tcp, socket: lost, registrations: registrations}
    assert {:keep_state, broker, _reconnect} = Broker.disconnected(:enter, :connected, broker)

    {client, server} = socket_pair()
    broker = %{broker | socket: client}

    assert {:keep_state_and_data, [{:reply, :from, {:error, :disconnected}}]} =
             Broker.connected({:call, :from}, {:publish, 7, ["early"]}, broker)

    assert {:keep_state, broker, [{:reply, :from, :ok}]} =
             Broker.connected({:call, :from}, {:register_producer, 7, producer}, broker)

    Broker.connected({:call, :from}, {:publish, 7, ["later"]}, broker)
    assert {:ok, "later"} = :gen_tcp.recv(server, 0, 1_000)
  end

  test "releases the monitors it held when the connection goes" do
    {client, _server} = socket_pair()
    # A producer outlives its connection's state, trapping the exit it is sent.
    producer =
      spawn(fn ->
        Process.flag(:trap_exit, true)
        Process.sleep(:infinity)
      end)

    monitor = Process.monitor(producer)

    broker = %Broker{
      socket: client,
      socket_module: :gen_tcp,
      buffer: <<>>,
      prev_backoff: 0,
      requests: %{},
      registrations: %{1 => {:producer, producer, monitor}},
      max_frame_size: 5_000_000
    }

    assert {:keep_state, %Broker{registrations: registrations}, _actions} =
             Broker.disconnected(:enter, :connected, broker)

    assert registrations == %{}

    Process.exit(producer, :kill)
    refute_receive {:DOWN, ^monitor, :process, ^producer, _reason}, 100
  end

  test "discards unexpected messages rather than crashing the connection" do
    broker = %Broker{socket: :current_socket}

    messages = [
      :stray_atom,
      {:hello, :world},
      {:ssl_passive, :current_socket},
      {:EXIT, self(), :normal}
    ]

    for message <- messages do
      assert :keep_state_and_data = Broker.connected(:info, message, broker),
             "expected #{inspect(message)} to be discarded"
    end
  end

  test "terminate/3 does not stop registered workers before their broker monitor fires" do
    consumer = start_supervised!(%{id: :broker_consumer, start: {Agent, :start_link, [fn -> :consumer end]}})
    producer = start_supervised!(%{id: :broker_producer, start: {Agent, :start_link, [fn -> :producer end]}})

    broker = %Broker{
      registrations: %{1 => {:consumer, consumer, make_ref()}, 2 => {:producer, producer, make_ref()}}
    }

    assert Broker.terminate(:normal, :connected, broker) == :ok
    assert Process.alive?(consumer)
    assert Process.alive?(producer)
  end

  defp buffered({head, pending, _size}), do: :erlang.iolist_to_binary([head | pending])
  defp buffered(binary) when is_binary(binary), do: binary

  defp down(broker, monitor_ref, pid \\ self()) do
    Broker.connected(:info, {:DOWN, monitor_ref, :process, pid, :shutdown}, broker)
  end

  defp open_session(command) do
    {:open_scalable_session, self(), System.unique_integer([:positive]), command,
     System.monotonic_time(:millisecond) + 60_000}
  end

  defp subscribe(broker, server) do
    command = %Proto.CommandScalableTopicSubscribe{
      topic: "topic://public/default/t",
      subscription: "sub",
      consumer_name: "stream",
      consumer_type: :STREAM
    }

    broker = %{broker | request_timeout: 100}

    assert {:keep_state, broker, [{:reply, :from, {:ok, id}}]} =
             Broker.connected({:call, :from}, open_session(command), broker)

    assert {:ok, %Proto.CommandScalableTopicSubscribe{consumer_id: ^id}} = read_command(server)

    {broker, id}
  end

  defp exit_while_subscribing(broker, server) do
    {broker, id} = subscribe(broker, server)

    %{^id => {:scalable_consumer, _owner, monitor}} = broker.registrations
    assert {:keep_state, broker} = down(broker, monitor)
    assert {:error, :timeout} = :gen_tcp.recv(server, 0, 100)

    {broker, id}
  end

  defp age_requests(broker, by) do
    requests = Map.new(broker.requests, fn {id, {from, timestamp}} -> {id, {from, timestamp - by}} end)

    %{broker | requests: requests}
  end

  defp dead_pid do
    pid = spawn(fn -> :ok end)
    ref = Process.monitor(pid)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}

    pid
  end

  defp socket_pair do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false])
    {:ok, port} = :inet.port(listen)
    {:ok, client} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false])
    {:ok, server} = :gen_tcp.accept(listen, 1_000)
    :ok = :gen_tcp.close(listen)

    {client, server}
  end

  defp read_command(server) do
    {:ok, <<size::32>> = head} = :gen_tcp.recv(server, 4, 1_000)
    {:ok, body} = :gen_tcp.recv(server, size, 1_000)

    Protocol.decode(head <> body)
  end

  test "disconnects when its current socket closes or fails, over TCP or TLS" do
    broker = %Broker{socket: :current_socket}

    for event <- [
          {:tcp_closed, :current_socket},
          {:ssl_closed, :current_socket},
          {:tcp_error, :current_socket, :etimedout},
          {:ssl_error, :current_socket, :etimedout}
        ] do
      assert {:next_state, :disconnected, ^broker} = Broker.connected(:info, event, broker)
    end
  end

  test "ignores lifecycle events from stale sockets" do
    broker = %Broker{socket: :current_socket}

    events = [
      {:tcp_closed, :stale_socket},
      {:ssl_closed, :stale_socket},
      {:tcp_error, :stale_socket, :closed},
      {:ssl_error, :stale_socket, :closed}
    ]

    for event <- events do
      assert :keep_state_and_data = Broker.connected(:info, event, broker)
    end
  end

  test "closes a producer on the server and keeps it registered" do
    {client, server} = socket_pair()
    registration = {:producer, self(), make_ref()}
    broker = %Broker{socket_module: :gen_tcp, socket: client, registrations: %{3 => registration}}

    assert {:keep_state, updated} = Broker.connected(:cast, {:close_producer, 3}, broker)
    assert updated.registrations == %{3 => registration}
    assert {:ok, %Proto.CommandCloseProducer{producer_id: 3, request_id: request_id}} = read_command(server)
    assert %{^request_id => {:closed, _sent_at}} = updated.requests
  end

  test "tells a producer which connection forwards its close" do
    broker = %Broker{registrations: %{3 => {:producer, self(), make_ref()}}}
    command = %Proto.CommandCloseProducer{producer_id: 3}
    connection = self()

    {result, _log} = with_log(fn -> Broker.connected(:internal, {:command, command}, broker) end)

    assert :keep_state_and_data = result
    assert_received {:broker_message, ^command, ^connection}
  end

  describe "a monitored process exiting" do
    setup do
      {client, server} = socket_pair()

      %{broker: %Broker{socket_module: :gen_tcp, socket: client}, server: server}
    end

    test "closes the consumer it was registered as", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      broker = %{broker | registrations: %{7 => {:consumer, self(), monitor_ref}}}

      {result, log} = with_log(fn -> down(broker, monitor_ref) end)

      assert {:keep_state, updated} = result
      assert updated.registrations == %{}
      assert {:ok, %Proto.CommandCloseConsumer{consumer_id: 7}} = read_command(server)
      assert log =~ "Consumer 7 exited: :shutdown, sending CloseConsumer to server"
    end

    test "closes the producer it was registered as", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      broker = %{broker | registrations: %{3 => {:producer, self(), monitor_ref}}}

      {result, log} = with_log(fn -> down(broker, monitor_ref) end)

      assert {:keep_state, updated} = result
      assert updated.registrations == %{}
      assert {:ok, %Proto.CommandCloseProducer{producer_id: 3}} = read_command(server)
      assert log =~ "Producer 3 exited: :shutdown, sending CloseProducer to server"
    end

    test "leaves the other registrations alone when a consumer exits", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      sibling = {:consumer, spawn(fn -> :ok end), make_ref()}
      producer = {:producer, spawn(fn -> :ok end), make_ref()}
      broker = %{broker | registrations: %{7 => {:consumer, self(), monitor_ref}, 8 => sibling, 3 => producer}}

      assert {:keep_state, updated} = down(broker, monitor_ref)
      assert updated.registrations == %{8 => sibling, 3 => producer}
      assert {:ok, %Proto.CommandCloseConsumer{consumer_id: 7}} = read_command(server)
    end

    test "leaves the other registrations alone when a producer exits", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      sibling = {:producer, spawn(fn -> :ok end), make_ref()}
      consumer = {:consumer, spawn(fn -> :ok end), make_ref()}
      broker = %{broker | registrations: %{3 => {:producer, self(), monitor_ref}, 4 => sibling, 7 => consumer}}

      assert {:keep_state, updated} = down(broker, monitor_ref)
      assert updated.registrations == %{4 => sibling, 7 => consumer}
      assert {:ok, %Proto.CommandCloseProducer{producer_id: 3}} = read_command(server)
    end

    test "sends nothing for a process that was never registered", %{broker: broker, server: server} do
      assert {:keep_state, updated} = down(broker, make_ref())
      assert updated == broker

      # TCP preserves order, so anything the broker had written would arrive ahead of this.
      :ok = :gen_tcp.send(broker.socket, "sentinel")
      assert {:ok, "sentinel"} = :gen_tcp.recv(server, 8, 1_000)
    end

    test "deregisters even when the close cannot be sent", %{broker: broker, server: server} do
      :ok = :gen_tcp.close(server)
      :ok = :gen_tcp.close(broker.socket)

      monitor_ref = make_ref()
      broker = %{broker | registrations: %{7 => {:consumer, self(), monitor_ref}}}

      {result, log} = with_log(fn -> down(broker, monitor_ref) end)

      assert {:keep_state, updated} = result
      assert updated.registrations == %{}
      assert log =~ "Failed to send CloseConsumer for consumer 7"
    end

    test "registers the close so its reply is not reported as unmatched", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      broker = %{broker | registrations: %{7 => {:consumer, self(), monitor_ref}}}

      assert {:keep_state, updated} = down(broker, monitor_ref)
      assert {:ok, %Proto.CommandCloseConsumer{request_id: request_id}} = read_command(server)
      assert Map.has_key?(updated.requests, request_id)

      success = %Proto.CommandSuccess{request_id: request_id}

      {result, log} = with_log(fn -> Broker.connected(:internal, {:command, success}, updated) end)

      assert {:keep_state, replied} = result
      assert replied.requests == %{}
      refute log =~ "No requester found"
    end

    test "lets the sweeper time out a close the server never acknowledged", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      registrations = %{7 => {:consumer, dead_pid(), monitor_ref}}
      broker = %{broker | registrations: registrations, request_timeout: 1_000, cleanup_interval: 60_000}

      assert {:keep_state, pending} = down(broker, monitor_ref, dead_pid())
      assert {:ok, %Proto.CommandCloseConsumer{}} = read_command(server)
      assert map_size(pending.requests) == 1

      aged = age_requests(pending, 60_000)

      assert {:keep_state, cleaned, _actions} =
               Broker.connected({:timeout, :cleanup_stale_requests}, nil, aged)

      assert cleaned.requests == %{}
    end
  end

  test "warns about a reply nobody is waiting for" do
    broker = %Broker{}
    success = %Proto.CommandSuccess{request_id: 12_345}

    {result, log} = with_log(fn -> Broker.connected(:internal, {:command, success}, broker) end)

    assert {:keep_state, _broker} = result
    assert log =~ "No requester found for request 12345"
  end

  test "hands an error for an answered request to its producers" do
    broker = %Broker{registrations: %{3 => {:producer, self(), make_ref()}}}
    error = %Proto.CommandError{request_id: 12_345, error: :ProducerFenced, message: "Fenced out"}

    assert :keep_state_and_data = Broker.connected(:internal, {:command, error}, broker)
    assert_received {:broker_message, ^error}
  end

  test "tells a producer which connection forwards its send error" do
    broker = %Broker{registrations: %{3 => {:producer, self(), make_ref()}}}
    error = %Proto.CommandSendError{producer_id: 3, sequence_id: 1, error: :PersistenceError}
    connection = self()

    assert :keep_state_and_data = Broker.connected(:internal, {:command, error}, broker)
    assert_received {:send_error, ^error, ^connection}
  end

  describe "reaching the end of a terminated topic" do
    test "hands the command to the consumer it names" do
      broker = %Broker{registrations: %{7 => {:consumer, self(), make_ref()}}}
      command = %Proto.CommandReachedEndOfTopic{consumer_id: 7}

      assert :keep_state_and_data = Broker.connected(:internal, {:command, command}, broker)
      assert_receive {:broker_message, ^command}
    end

    test "drops it for a consumer that has already gone" do
      broker = %Broker{}
      command = %Proto.CommandReachedEndOfTopic{consumer_id: 7}

      assert :keep_state_and_data = Broker.connected(:internal, {:command, command}, broker)
      refute_receive {:broker_message, _command}, 100
    end
  end

  describe "scalable topic sessions" do
    setup do
      {client, server} = socket_pair()

      broker = %Broker{socket_module: :gen_tcp, socket: client, supports_scalable_topics: true}
      %{broker: broker, server: server}
    end

    test "records whether the broker serves scalable topics" do
      flags = %Proto.FeatureFlags{supports_scalable_topics: true}

      for {feature_flags, expected} <- [{flags, true}, {%Proto.FeatureFlags{}, false}, {nil, false}] do
        command = %Proto.CommandConnected{server_version: "test", protocol_version: 21, feature_flags: feature_flags}

        assert {:keep_state, updated} =
                 fn -> Broker.connected(:internal, {:command, command}, %Broker{}) end |> with_log() |> elem(0)

        assert updated.supports_scalable_topics == expected
      end
    end

    test "opens a session with a lookup and routes the broker's updates to its watcher", %{broker: broker, server: server} do
      call = open_session(%Proto.CommandScalableTopicLookup{topic: "topic://public/default/t", create_if_missing: false})

      assert {:keep_state, broker, [{:reply, :from, {:ok, session_id}}]} =
               Broker.connected({:call, :from}, call, broker)

      assert {:ok,
              %Proto.CommandScalableTopicLookup{
                session_id: ^session_id,
                topic: "topic://public/default/t",
                create_if_missing: false
              }} = read_command(server)

      update = %Proto.CommandScalableTopicUpdate{session_id: session_id}
      assert :keep_state_and_data = Broker.connected(:internal, {:command, update}, broker)
      assert_receive {:scalable_topic_update, _broker, ^update}
    end

    test "answers a watch it cannot send as disconnected, which is retried", %{broker: broker} do
      :ok = :gen_tcp.close(broker.socket)
      call = open_session(%Proto.CommandScalableTopicLookup{topic: "topic://public/default/t"})

      assert {:keep_state, broker, [{:reply, :from, {:error, :disconnected}}]} =
               Broker.connected({:call, :from}, call, broker)

      assert broker.registrations == %{}
      assert Pulsar.Backoff.retryable?(:disconnected)
    end

    test "turns a watch away until the handshake says scalable topics are served", %{broker: broker} do
      call = open_session(%Proto.CommandScalableTopicLookup{topic: "topic://public/default/t"})

      answers = [{nil, {:error, :disconnected}}, {false, {:error, :scalable_topics_not_supported}}]

      for {supported, expected} <- answers do
        broker = %{broker | supports_scalable_topics: supported}

        assert {:keep_state_and_data, [{:reply, :from, ^expected}]} =
                 Broker.connected({:call, :from}, call, broker)
      end
    end

    test "routes the initial assignment and later changes, and unsubscribes on close", %{broker: broker, server: server} do
      command = %Proto.CommandScalableTopicSubscribe{
        topic: "topic://public/default/t",
        subscription: "sub",
        consumer_name: "stream",
        consumer_type: :STREAM
      }

      assert {:keep_state, broker, [{:reply, :from, {:ok, id}}]} =
               Broker.connected({:call, :from}, open_session(command), broker)

      assert {:ok, %Proto.CommandScalableTopicSubscribe{consumer_id: ^id, request_id: ^id, consumer_type: :STREAM}} =
               read_command(server)

      assignment = %Proto.ScalableConsumerAssignment{layout_epoch: 1}
      response = %Proto.CommandScalableTopicSubscribeResponse{request_id: id, assignment: assignment}
      assert {:keep_state, broker} = Broker.connected(:internal, {:command, response}, broker)
      assert_receive {:scalable_assignment, _broker, ^id, ^response}

      update = %Proto.CommandScalableTopicAssignmentUpdate{consumer_id: id, assignment: assignment}
      assert :keep_state_and_data = Broker.connected(:internal, {:command, update}, broker)
      assert_receive {:scalable_assignment, _broker, ^id, ^assignment}

      assert {:keep_state, broker} = Broker.connected(:cast, {:unwatch_scalable_topic, id}, broker)
      assert broker.registrations == %{}
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id, request_id: request}} = read_command(server)

      assert {:keep_state, broker} =
               Broker.connected(:internal, {:command, %Proto.CommandSuccess{request_id: request}}, broker)

      assert broker.requests == %{}
    end

    test "retries a rejected clean leave on its connection until the broker accepts it", %{
      broker: broker,
      server: server
    } do
      id = 7
      broker = %{broker | registrations: %{id => {:scalable_consumer, self(), make_ref()}}}
      assert {:keep_state, broker} = Broker.connected(:cast, {:unwatch_scalable_topic, id}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id, request_id: request}} = read_command(server)

      error = %Proto.CommandError{request_id: request, error: :UnknownError, message: "metadata store unavailable"}

      {{:keep_state, broker}, log} = with_log(fn -> Broker.connected(:internal, {:command, error}, broker) end)
      assert log =~ "Leaving scalable consumer #{id} failed"
      assert_receive {:retry_scalable_leave, {_socket, ^id, _backoff}} = retry, 1_000

      assert {:keep_state, broker} = Broker.connected(:info, retry, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id, request_id: request}} = read_command(server)

      assert {:keep_state, broker} =
               Broker.connected(:internal, {:command, %Proto.CommandSuccess{request_id: request}}, broker)

      assert broker.requests == %{}

      stale = {:retry_scalable_leave, {:previous_socket, id, 100}}
      assert :keep_state_and_data = Broker.connected(:info, stale, broker)
      assert {:error, :timeout} = :gen_tcp.recv(server, 0, 100)
    end

    test "stops retrying a clean leave once the controller has moved", %{broker: broker, server: server} do
      id = 7
      broker = %{broker | registrations: %{id => {:scalable_consumer, self(), make_ref()}}}
      assert {:keep_state, broker} = Broker.connected(:cast, {:unwatch_scalable_topic, id}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{request_id: request}} = read_command(server)

      error = %Proto.CommandError{
        request_id: request,
        error: :UnknownError,
        message: "This broker is not the leader for topic: topic://public/default/t"
      }

      assert {:keep_state, broker} = Broker.connected(:internal, {:command, error}, broker)
      assert broker.requests == %{}
      refute_receive {:retry_scalable_leave, _leave}, 300
    end

    test "leaves only after the broker has answered an in-flight registration", %{
      broker: broker,
      server: server
    } do
      id = 7

      broker = %{
        broker
        | request_timeout: 1_000,
          registrations: %{id => {:scalable_consumer, self(), make_ref()}},
          unanswered_subscribes: MapSet.new([id])
      }

      assert {:keep_state, broker} = Broker.connected(:cast, {:unwatch_scalable_topic, id}, broker)
      assert {:error, :timeout} = :gen_tcp.recv(server, 0, 100)

      assignment = %Proto.ScalableConsumerAssignment{layout_epoch: 1}
      response = %Proto.CommandScalableTopicSubscribeResponse{request_id: id, assignment: assignment}
      assert {:keep_state, broker} = Broker.connected(:internal, {:command, response}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)
      assert broker.registrations == %{}
    end

    test "leaves at the request timeout when an in-flight registration is never answered", %{
      broker: broker,
      server: server
    } do
      id = 7
      broker = %{broker | unanswered_subscribes: MapSet.new([id])}
      assert {:keep_state, broker} = Broker.connected(:info, {:expire_scalable_session, id}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)
      assert broker.unanswered_subscribes == MapSet.new()

      assert :keep_state_and_data = Broker.connected(:info, {:expire_scalable_session, id}, broker)
    end

    test "starts a leave's expiry when its owner exits, not when it subscribes", %{broker: broker, server: server} do
      {broker, id} = subscribe(broker, server)
      refute_receive {:expire_scalable_session, ^id}, 2 * broker.request_timeout

      %{^id => {:scalable_consumer, _owner, monitor}} = broker.registrations
      left_at = System.monotonic_time(:millisecond)
      assert {:keep_state, _broker} = down(broker, monitor)

      assert_receive {:expire_scalable_session, ^id}, 1_000
      assert System.monotonic_time(:millisecond) - left_at >= broker.request_timeout
    end

    test "leaves once, on the answer, when the owner exits during its registration", %{broker: broker, server: server} do
      {broker, id} = exit_while_subscribing(broker, server)

      response = %Proto.CommandScalableTopicSubscribeResponse{
        request_id: id,
        assignment: %Proto.ScalableConsumerAssignment{}
      }

      assert {:keep_state, broker} = Broker.connected(:internal, {:command, response}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)
      refute_received {:scalable_assignment, _broker, ^id, _response}

      assert_receive {:expire_scalable_session, ^id} = expiry, 1_000
      assert :keep_state_and_data = Broker.connected(:info, expiry, broker)
      assert {:error, :timeout} = :gen_tcp.recv(server, 0, 100)
    end

    test "leaves once, at the timeout, when the owner exits during a registration never answered", %{
      broker: broker,
      server: server
    } do
      {broker, id} = exit_while_subscribing(broker, server)

      assert_receive {:expire_scalable_session, ^id} = expiry, 1_000
      assert {:keep_state, broker} = Broker.connected(:info, expiry, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)

      response = %Proto.CommandScalableTopicSubscribeResponse{
        request_id: id,
        assignment: %Proto.ScalableConsumerAssignment{}
      }

      assert :keep_state_and_data = Broker.connected(:internal, {:command, response}, broker)
      assert {:error, :timeout} = :gen_tcp.recv(server, 0, 100)
      refute_received {:scalable_assignment, _broker, ^id, _response}
    end

    test "retries a clean leave the broker never answers", %{broker: broker, server: server} do
      id = 7
      broker = %{broker | request_timeout: 1_000, registrations: %{id => {:scalable_consumer, self(), make_ref()}}}
      assert {:keep_state, broker} = Broker.connected(:cast, {:unwatch_scalable_topic, id}, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)

      {{:keep_state, broker, _actions}, _log} =
        with_log(fn -> Broker.connected({:timeout, :cleanup_stale_requests}, nil, age_requests(broker, 60_000)) end)

      socket = broker.socket
      assert_receive {:retry_scalable_leave, {^socket, ^id, _backoff}} = retry, 1_000
      assert {:keep_state, _broker} = Broker.connected(:info, retry, broker)
      assert {:ok, %Proto.CommandScalableTopicUnsubscribe{consumer_id: ^id}} = read_command(server)
    end

    test "closes a session it holds no watcher for once the broker sends it an update", %{broker: broker, server: server} do
      update = %Proto.CommandScalableTopicUpdate{session_id: 7}

      assert {:keep_state, _broker} = Broker.connected(:internal, {:command, update}, broker)
      assert {:ok, %Proto.CommandScalableTopicClose{session_id: 7}} = read_command(server)
      refute_received {:scalable_topic_update, _broker, _update}
    end

    test "closes a session on request", %{broker: broker, server: server} do
      broker = %{broker | registrations: %{7 => {:layout_watch, self(), make_ref()}}}

      assert {:keep_state, updated} = Broker.connected(:cast, {:unwatch_scalable_topic, 7}, broker)
      assert updated.registrations == %{}
      assert {:ok, %Proto.CommandScalableTopicClose{session_id: 7}} = read_command(server)
    end

    test "closes the session of a watcher that exits", %{broker: broker, server: server} do
      monitor_ref = make_ref()
      broker = %{broker | registrations: %{7 => {:layout_watch, self(), monitor_ref}}}

      assert {:keep_state, updated} = down(broker, monitor_ref)
      assert updated.registrations == %{}
      assert {:ok, %Proto.CommandScalableTopicClose{session_id: 7}} = read_command(server)
    end

    test "tells each watcher its session is lost when the connection goes", %{broker: broker} do
      broker = %{broker | registrations: %{7 => {:layout_watch, self(), Process.monitor(self())}}}

      {result, _log} = with_log(fn -> Broker.disconnected(:enter, :connected, broker) end)

      assert {:keep_state, cleared, _actions} = result
      assert cleared.registrations == %{}
      assert cleared.supports_scalable_topics == nil
      assert_receive {:scalable_topic_session_lost, _broker, 7}
    end
  end

  describe "authenticating" do
    for {auth, token} <- [
          {[type: TokenAuth, opts: [token: "secret"]], "secret"},
          {[opts: [token: "secret"], type: TokenAuth], "secret"},
          {[type: TokenAuth], "default-token"}
        ] do
      test "connects with the credentials of auth: #{inspect(auth)}" do
        {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false])
        {:ok, port} = :inet.port(listen)
        opts = [connection_slot: 0, auth: unquote(auth)]
        start_supervised!(%{id: :broker, start: {Broker, :start_link, ["pulsar://127.0.0.1:#{port}", opts]}})
        {:ok, server} = :gen_tcp.accept(listen, 1_000)

        assert {:ok, %Proto.CommandConnect{auth_method_name: "token", auth_data: unquote(token)}} = read_command(server)
      end
    end
  end

  describe "opening a scalable session" do
    test "sends nothing for an open its caller stopped waiting for" do
      {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false])
      {:ok, port} = :inet.port(listen)
      handler = make_ref()
      :ok = :telemetry.attach(handler, [:pulsar, :connection, :connected], &__MODULE__.forward_telemetry/4, self())
      on_exit(fn -> :telemetry.detach(handler) end)

      broker =
        start_supervised!(%{
          id: :broker,
          start: {Broker, :start_link, ["pulsar://127.0.0.1:#{port}", [connection_slot: 0]]}
        })

      {:ok, server} = :gen_tcp.accept(listen, 1_000)
      :ok = :gen_tcp.close(listen)
      assert {:ok, %Proto.CommandConnect{}} = read_command(server)

      flags = %Proto.FeatureFlags{supports_scalable_topics: true}
      handshake = %Proto.CommandConnected{server_version: "test", protocol_version: 21, feature_flags: flags}
      :ok = :gen_tcp.send(server, Protocol.encode(handshake))
      name = "127.0.0.1:#{port}#0"
      assert_receive {:telemetry, [:pulsar, :connection, :connected], _measurements, %{broker: ^name}}, 1_000

      lookup = %Proto.CommandScalableTopicLookup{topic: "topic://public/default/t"}

      subscribe = %Proto.CommandScalableTopicSubscribe{
        topic: "topic://public/default/t",
        subscription: "sub",
        consumer_name: "stream",
        consumer_type: :STREAM
      }

      :ok = :sys.suspend(broker)
      assert {:error, :timeout} = Broker.open_scalable_session(broker, self(), lookup, 50)
      assert {:error, :timeout} = Broker.open_scalable_session(broker, self(), subscribe, 50)
      :ok = :sys.resume(broker)

      # TCP preserves order, so a command sent for either abandoned open would arrive first.
      assert {:ok, id} = Broker.open_scalable_session(broker, self(), lookup)
      assert {:ok, %Proto.CommandScalableTopicLookup{session_id: ^id}} = read_command(server)
    end

    test "cancels the id of an open its caller stopped waiting for" do
      connection = start_supervised!({BrokerStub, self()})
      lookup = %Proto.CommandScalableTopicLookup{topic: "topic://public/default/t"}

      assert {:error, :timeout} = Broker.open_scalable_session(connection, self(), lookup, 50)
      assert_receive {:broker_call, {:open_scalable_session, _owner, id, ^lookup, _deadline}}
      assert_receive {:broker_cast, {:unwatch_scalable_topic, ^id}}
    end
  end

  describe "drop_ssl_opts/1" do
    test "strips TLS-only options before a plain TCP connect" do
      opts = [verify: :verify_peer, cacertfile: "/ca.pem", certfile: "/c.pem", keyfile: "/k.pem"]

      assert Broker.drop_ssl_opts(opts ++ [nodelay: true]) == [nodelay: true]
    end

    test "keeps socket options that are not keyword pairs" do
      # Keyword.drop/2 raised a FunctionClauseError on every one of these.
      opts = [:inet6, {:raw, 6, 1, <<1::32>>}, {:verify, :verify_peer}, {:nodelay, true}]

      assert Broker.drop_ssl_opts(opts) == [:inet6, {:raw, 6, 1, <<1::32>>}, {:nodelay, true}]
    end
  end
end
