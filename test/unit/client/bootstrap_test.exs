defmodule Pulsar.Client.BootstrapTest do
  use ExUnit.Case, async: true

  alias Pulsar.Client
  alias Pulsar.Client.Bootstrap
  alias Pulsar.Consumer
  alias Pulsar.Producer
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Test.Support.Utils

  @host "pulsar://127.0.0.1:1"

  test "starts declared roots during initialization" do
    client = :bootstrap_synchronous_declaration
    opts = [topic: "declared", name: :declared, client: client]

    start_supervised!({Client, name: client, host: @host})

    assert {:ok, %{pending: [], backoff: 0}} =
             Bootstrap.init({:producers, client_opts(client, opts)})

    assert [_producer] = Client.producers(client)
  end

  test "keeps only failed declarations in order and reports the last failure" do
    client = :bootstrap_mixed_declarations
    first = {Producer, [topic: "first", client: client]}
    second = {Producer, [topic: "second", client: client]}
    available = {Producer, [topic: "available", name: :available, client: client]}

    start_supervised!({Client, name: client, host: @host})
    start_supervised!(first)
    outsider = start_supervised!(second)

    {result, log} =
      ExUnit.CaptureLog.with_log(fn ->
        Bootstrap.init({:producers, [name: client, producers: [first, second, available]]})
      end)

    assert {:ok, %{pending: [^first, ^second]}} = result
    assert {:ok, _producer} = Client.lookup(:producers, :available, client)
    assert log =~ inspect({:already_started, outsider})
  end

  test "fails fast when a declared consumer's flow policy is no longer exported" do
    client = :bootstrap_missing_policy
    start_supervised!({Client, name: client, host: @host})

    opts = [
      client: client,
      topic: "orders",
      subscription_name: "billing",
      callback_module: DummyConsumer,
      flow_policy: {__MODULE__, :removed, []}
    ]

    assert_raise NimbleOptions.ValidationError, ~r/removed\/1/, fn ->
      Bootstrap.init({:consumers, [name: client, consumers: [{Consumer, opts}]]})
    end
  end

  test "accepts an already-started resource owned by the current resource supervisor" do
    client = :bootstrap_owned_resource
    opts = [topic: "owned", name: :owned, client: client]

    start_supervised!({Client, name: client, host: @host})
    {:ok, producer} = Producer.start(opts)

    bootstrap = start_supervised!({Bootstrap, {:producers, client_opts(client, opts)}})

    assert %{pending: [], backoff: 0} = :sys.get_state(bootstrap)
    assert Client.producers(client) == [producer]
  end

  test "retries an already-started resource not owned by the current resource supervisor" do
    client = :bootstrap_unowned_resource
    opts = [topic: "unowned", name: :unowned, client: client]

    start_supervised!({Client, name: client, host: @host})
    outsider = start_supervised!({Producer, opts})
    start_supervised!({Bootstrap, {:producers, client_opts(client, opts)}})

    assert Client.producers(client) == []

    stop_supervised(Producer.child_spec(opts).id)

    [replacement] =
      Utils.wait_for(fn -> Client.producers(client) end,
        until: &match?([_pid], &1),
        description: "the unowned name to be released and retried"
      )

    refute replacement == outsider
  end

  defp client_opts(client, producer) do
    [name: client, producers: [{Producer, producer}]]
  end
end
