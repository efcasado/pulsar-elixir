defmodule Pulsar.QueueConsumer.OptionsTest do
  use ExUnit.Case, async: true

  alias Pulsar.QueueConsumer.Options

  @required [topic: "topic://public/default/t", subscription_name: "s", callback_module: MyApp.Handler]

  defp validate!(opts), do: Options.validate!(Keyword.merge(@required, opts))

  def flow_decision(_flow, refill), do: {:grant, refill}

  test "starts a consumer on a shared, durable subscription, acknowledging each message, with nothing to poll" do
    opts = [] |> validate!() |> Options.to_consumer_options()

    assert opts[:subscription_type] == :shared
    assert opts[:ack_type] == :individual
    assert opts[:durable] == true
    assert opts[:read_compacted] == false
    assert opts[:partition_discovery_interval_ms] == false
  end

  test "answers only its own options, which validate to themselves again" do
    opts =
      validate!(
        name: :orders,
        initial_position: :earliest,
        start_timestamp: 1_000,
        flow_policy: {__MODULE__, :flow_decision, [10]},
        flow_initial: 50,
        redelivery_interval: 1_000,
        chunk_cleanup_interval: nil,
        schema: [type: :String],
        startup_jitter_ms: 10
      )

    refute Keyword.has_key?(opts, :subscription_type)
    assert Options.validate!(opts) == opts
  end

  test "refuses a topic that is not scalable" do
    assert_raise ArgumentError, ~r/consumes scalable topics \(topic:\/\/\)/, fn ->
      validate!(topic: "persistent://public/default/t")
    end
  end

  test "refuses a segment topic, pointing to the scalable topic it belongs to" do
    assert_raise ArgumentError,
                 ~r/consume that topic:\/\/ topic with Pulsar.QueueConsumer or Pulsar.StreamConsumer/,
                 fn ->
                   validate!(topic: "segment://public/default/t/0000-ffff-0")
                 end
  end

  test "refuses what it decides for itself, whatever the value" do
    for {key, value} <- Options.decided() do
      assert_raise ArgumentError, ~r/#{inspect(key)} is decided by Pulsar.QueueConsumer/, fn ->
        validate!([{key, value}])
      end
    end
  end

  test "refuses the consumer options it does not offer, saying why" do
    assert_raise ArgumentError,
                 ~r/:dead_letter_policy is not supported by Pulsar.QueueConsumer: the dead letter topic/,
                 fn ->
                   validate!(dead_letter_policy: [max_redelivery: 3])
                 end

    assert_raise ArgumentError, ~r/:start_message_id is not supported by Pulsar.QueueConsumer: .*:start_timestamp/, fn ->
      validate!(start_message_id: {1, 2})
    end
  end

  test "checks across options as any consumer does" do
    assert_raise ArgumentError, ~r/never receives a message/, fn -> validate!(flow_initial: 0) end
  end

  test "takes every consumer option it neither decides nor refuses" do
    offered = Options.schema() |> Keyword.keys() |> MapSet.new()

    for key <- [:flow_policy, :schema, :max_pending_chunked_messages, :startup_delay_ms] do
      assert MapSet.member?(offered, key)
    end

    for {key, _value} <- Options.decided() ++ Options.refused() do
      refute MapSet.member?(offered, key)
    end
  end

  test "refuses a list that is not keyword options the way a consumer does" do
    for validate <- [&Options.validate!/1, &Pulsar.Consumer.Options.validate!/1] do
      assert_raise ArgumentError, ~r/expected a keyword list/, fn -> validate.([:oops]) end
    end
  end
end
