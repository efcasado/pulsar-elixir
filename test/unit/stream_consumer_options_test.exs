defmodule Pulsar.StreamConsumer.OptionsTest do
  use ExUnit.Case, async: true

  alias Pulsar.StreamConsumer.Options

  @options [topic: "topic://public/default/orders", subscription_name: "orders", callback_module: __MODULE__]

  test "accepts scalable topics and preserves validated declaration options" do
    opts = Options.validate!(@options)
    assert Options.validate!(opts) == opts
    assert Options.to_consumer_options(opts)[:scalable_consumer_type] == :stream
  end

  test "owns subscription and acknowledgement mode and refuses ordering-breaking options" do
    assert_raise ArgumentError, ~r/:subscription_type is decided by Pulsar.StreamConsumer/, fn ->
      Options.validate!(@options ++ [subscription_type: :shared])
    end

    assert_raise ArgumentError, ~r/:redelivery_interval is not supported by Pulsar.StreamConsumer/, fn ->
      Options.validate!(@options ++ [redelivery_interval: 100])
    end

    assert_raise ArgumentError, ~r/:start_timestamp is not supported by Pulsar.StreamConsumer/, fn ->
      Options.validate!(@options ++ [start_timestamp: 1])
    end
  end

  test "refuses classic topics" do
    assert_raise ArgumentError, ~r/Pulsar.StreamConsumer consumes scalable topics/, fn ->
      Options.validate!(Keyword.put(@options, :topic, "persistent://public/default/orders"))
    end
  end
end
