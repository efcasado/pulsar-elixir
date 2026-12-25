defmodule Pulsar.Consumer.OptionsTest do
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Options
  alias Pulsar.Test.Support.Flow

  @required [topic: "t", subscription_name: "s", callback_module: MyApp.Handler]

  defp validate!(opts), do: Options.validate!(Keyword.merge(@required, opts))

  describe "validate!/1" do
    test "applies defaults for options that have one" do
      opts = validate!([])

      assert opts[:client] == :default
      assert opts[:subscription_type] == :shared
      assert opts[:flow_initial] == 100
      assert opts[:initial_position] == :latest
      assert opts[:durable] == true
    end

    test "buffers acknowledgements by default" do
      for opts <- [validate!([]), validate!(topic: "topic://public/default/t", consumer_type: :queue)] do
        assert opts[:ack_buffer_size] == 100
        assert opts[:ack_flush_interval_ms] == 100
      end

      assert validate!(ack_buffer_size: 1)[:ack_buffer_size] == 1
      assert validate!(ack_buffer_size: 10_000)[:ack_buffer_size] == 10_000
      assert validate!(ack_flush_interval_ms: 5)[:ack_flush_interval_ms] == 5
    end

    test "stream consumers reject both ACK buffer options" do
      for option <- [:ack_buffer_size, :ack_flush_interval_ms] do
        assert_raise ArgumentError, ~r/stream consumers track acknowledgement receipts/, fn ->
          validate!([{:topic, "topic://public/default/t"}, {:consumer_type, :stream}, {option, 10}])
        end
      end
    end

    test "rejects invalid ACK buffer options" do
      intervals = [[ack_flush_interval_ms: 0], [ack_flush_interval_ms: 9_223_372_036_854_775_807]]

      for opts <- [[ack_buffer_size: 0], [ack_buffer_size: 10_001]] ++ intervals do
        assert_raise NimbleOptions.ValidationError, fn -> validate!(opts) end
      end
    end

    test "defaults the startup delays and partition discovery" do
      opts = validate!([])

      assert opts[:startup_delay_ms] == 0
      assert opts[:startup_jitter_ms] == 0
      assert opts[:partition_discovery_interval_ms] == 60_000
    end

    test "defaults the flow policy to :auto" do
      assert validate!([])[:flow_policy] == :auto
    end

    test "keeps flow_initial under a policy of its own, so a worker still starts with a window" do
      policy = {Flow, :never, []}
      opts = validate!(flow_policy: policy, flow_initial: 25)

      assert opts[:flow_policy] == policy
      assert opts[:flow_initial] == 25
    end

    test "rejects an automatic consumer that would be granted nothing to start with" do
      assert_raise ArgumentError, ~r/never receives a message/, fn ->
        validate!(flow_policy: :auto, flow_initial: 0)
      end
    end

    test "allows a policy of its own to start with nothing, since permits can come from elsewhere" do
      policy = {Flow, :never, []}

      assert validate!(flow_policy: policy, flow_initial: 0)[:flow_policy] == policy
    end

    test "rejects a policy whose function cannot take the flow it would be given" do
      assert_raise NimbleOptions.ValidationError, ~r|never/2|, fn ->
        validate!(flow_policy: {Flow, :never, [:extra]})
      end
    end

    test "rejects more permits than the broker accepts in one grant" do
      assert_raise NimbleOptions.ValidationError, ~r/:flow_initial/, fn -> validate!(flow_initial: 2_147_483_648) end
      assert_raise NimbleOptions.ValidationError, ~r/:flow_refill/, fn -> validate!(flow_refill: 2_147_483_648) end
    end

    test "rejects a policy that is neither :auto nor an MFA" do
      assert_raise NimbleOptions.ValidationError, ~r/:auto or a \{module, function, args\}/, fn ->
        validate!(flow_policy: :whenever)
      end
    end

    test "accepts a name as either a string or an atom" do
      assert validate!(name: "named-consumer")[:name] == "named-consumer"
      assert validate!(name: MyApp.Consumer)[:name] == MyApp.Consumer
    end

    test "rejects an unknown subscription type" do
      assert_raise NimbleOptions.ValidationError, ~r/:subscription_type/, fn ->
        validate!(subscription_type: :Whatever)
      end
    end

    test "rejects the removed consumer count option" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options.*:consumer_count/, fn ->
        validate!(consumer_count: 2)
      end
    end

    test "accepts a start_message_id as a ledger and entry pair" do
      assert validate!(start_message_id: {1, 2})[:start_message_id] == {1, 2}

      assert_raise NimbleOptions.ValidationError, ~r/:start_message_id/, fn ->
        validate!(start_message_id: 1)
      end
    end

    test "rejects unknown options" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options.*:flow_intial.*:nonsense/, fn ->
        validate!(flow_intial: 10, nonsense: true)
      end
    end
  end

  describe "validate!/1 ack type" do
    test "acknowledges individually by default" do
      assert validate!([])[:ack_type] == :individual
    end

    for subscription_type <- [:exclusive, :failover] do
      test "allows cumulative acks on a #{subscription_type} subscription, which has one cursor" do
        opts = validate!(ack_type: :cumulative, subscription_type: unquote(subscription_type))

        assert opts[:ack_type] == :cumulative
      end
    end

    test "allows cumulative and batch-index acknowledgement together" do
      opts =
        validate!(
          ack_type: :cumulative,
          batch_index_ack_enabled: true,
          subscription_type: :exclusive
        )

      assert opts[:ack_type] == :cumulative
      assert opts[:batch_index_ack_enabled]
    end

    for subscription_type <- [:shared, :key_shared] do
      test "refuses cumulative acks on a #{subscription_type} subscription the broker would reject" do
        assert_raise ArgumentError, ~r/no single cursor/, fn ->
          validate!(ack_type: :cumulative, subscription_type: unquote(subscription_type))
        end
      end
    end

    test "refuses cumulative acks on the default subscription type rather than defaulting around it" do
      assert_raise ArgumentError, ~r/:shared subscription/, fn ->
        validate!(ack_type: :cumulative)
      end
    end

    test "rejects an unknown ack type" do
      assert_raise NimbleOptions.ValidationError, ~r/:ack_type/, fn ->
        validate!(ack_type: :Cumulative)
      end
    end
  end

  describe "validate!/1 with a dead letter policy" do
    test "is absent unless asked for" do
      refute Keyword.has_key?(validate!([]), :dead_letter_policy)
    end

    test "requires a redelivery threshold once asked for" do
      assert validate!(dead_letter_policy: [max_redelivery: 3])[:dead_letter_policy] ==
               [max_redelivery: 3]

      assert_raise NimbleOptions.ValidationError, ~r/required :max_redelivery option not found/, fn ->
        validate!(dead_letter_policy: [topic: "a-dlq"])
      end

      assert_raise NimbleOptions.ValidationError, ~r/:max_redelivery/, fn ->
        validate!(dead_letter_policy: [max_redelivery: nil])
      end
    end

    test "rejects a misspelled key rather than silently disabling the policy" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options \[:max_redeliveries\]/, fn ->
        validate!(dead_letter_policy: [max_redeliveries: 3])
      end
    end
  end

  describe "validate!/1 chunk cleanup" do
    test "sweeps every 30 seconds by default" do
      assert validate!([])[:chunk_cleanup_interval] == 30_000
    end

    test "accepts false, and nil as its alias, to disable the sweep" do
      # docs/chunking.md documented nil before the schema existed.
      assert validate!(chunk_cleanup_interval: false)[:chunk_cleanup_interval] == false
      assert validate!(chunk_cleanup_interval: nil)[:chunk_cleanup_interval] == false
    end

    test "rejects an interval that would sweep continuously" do
      assert_raise NimbleOptions.ValidationError, ~r/:chunk_cleanup_interval/, fn ->
        validate!(chunk_cleanup_interval: 0)
      end
    end
  end

  describe "validate!/1 with dead letter producer options" do
    defp policy(producer), do: [dead_letter_policy: [max_redelivery: 3, producer: producer]]

    test "accepts producer options" do
      assert validate!(policy(compression: :lz4))[:dead_letter_policy][:producer] == [compression: :lz4]
    end

    test "rejects an option no producer has" do
      assert_raise NimbleOptions.ValidationError, ~r/nonsense/, fn ->
        validate!(policy(nonsense: true))
      end
    end

    test "rejects an option with the wrong value, naming what it accepts" do
      assert_raise NimbleOptions.ValidationError, ~r/compression/, fn ->
        validate!(policy(compression: :LZ4))
      end
    end

    # These come from the consumer that owns the producer, so accepting them would silently
    # either be overridden or detach the producer from its consumer.
    for managed <- [:topic, :client, :name] do
      test "rejects #{managed}, which the consumer decides" do
        assert_raise NimbleOptions.ValidationError, ~r/belongs to the consumer/, fn ->
          validate!(policy([{unquote(managed), "nope"}]))
        end
      end
    end
  end

  describe "validate!/1 on a classic consumer" do
    test "is the default type" do
      assert validate!([])[:consumer_type] == :classic
    end

    test "refuses a scalable topic, naming the types that consume one" do
      assert_raise ArgumentError, ~r/consumed with consumer_type: :queue or :stream/, fn ->
        validate!(topic: "topic://public/default/t")
      end
    end
  end

  for type <- [:classic, :queue] do
    describe "validate!/1 with the dead letter policy of a #{type} consumer" do
      test "accepts a scalable dead letter topic" do
        policy = [max_redelivery: 3, topic: "topic://public/default/dlq"]

        assert validate!(consumer_type: unquote(type), dead_letter_policy: policy)[:dead_letter_policy] == policy
      end

      test "refuses a segment as the dead letter topic, pointing to the scalable topic it belongs to" do
        policy = [max_redelivery: 3, topic: "segment://public/default/dlq/0000-ffff-0"]

        assert_raise ArgumentError, ~r/publish to that topic:\/\/ topic/, fn ->
          validate!(consumer_type: unquote(type), dead_letter_policy: policy)
        end
      end

      test "refuses producer options the scalable path does not offer for a scalable dead letter topic" do
        for producer <- [[producer_type: :classic], [chunking_enabled: true]] do
          policy = [max_redelivery: 3, topic: "topic://public/default/dlq", producer: producer]

          assert_raise ArgumentError, ~r/dead letter producer cannot publish to "topic:\/\/public\/default\/dlq"/, fn ->
            validate!(consumer_type: unquote(type), dead_letter_policy: policy)
          end
        end
      end
    end
  end

  test "validate!/1 checks the dead letter producer against the default dead letter topic of a scalable topic" do
    policy = [max_redelivery: 3, producer: [chunking_enabled: true]]

    assert_raise ArgumentError, ~r/"topic:\/\/public\/default\/t-s-DLQ": chunking is not supported/, fn ->
      validate!(topic: "topic://public/default/t", consumer_type: :queue, dead_letter_policy: policy)
    end
  end

  test "validate!/1 refuses a segment topic for every type, pointing to the scalable topic it belongs to" do
    for type <- [:classic, :queue, :stream] do
      assert_raise ArgumentError, ~r/consume that topic:\/\/ topic with consumer_type: :queue or :stream/, fn ->
        validate!(topic: "segment://public/default/t/0000-ffff-0", consumer_type: type)
      end
    end
  end

  test "validate!/1 refuses a list that is not keyword options before looking at its type" do
    assert_raise ArgumentError, ~r/expected a keyword list/, fn -> Options.validate!([:oops]) end
  end

  test "validate!/1 refuses an unknown type" do
    assert_raise NimbleOptions.ValidationError, ~r/:consumer_type/, fn -> validate!(consumer_type: :checkpoint) end
  end

  for type <- [:queue, :stream] do
    describe "validate!/1 on a #{type} consumer" do
      @scalable [topic: "topic://public/default/t", consumer_type: type]

      test "refuses what it decides for itself, whatever the value" do
        for {key, value} <- Options.decided(unquote(type)) do
          assert_raise ArgumentError, ~r/#{inspect(key)} is decided by a #{unquote(type)} consumer/, fn ->
            validate!(@scalable ++ [{key, value}])
          end
        end
      end

      test "refuses the options it does not offer, saying why" do
        for {key, reason} <- Options.refused(unquote(type)) do
          assert_raise ArgumentError,
                       ~r/#{inspect(key)} is not supported by a #{unquote(type)} consumer: #{Regex.escape(reason)}/,
                       fn -> validate!(@scalable ++ [{key, nil}]) end
        end
      end

      test "validates its options to themselves again, without what it decides" do
        # The queue consumer offers seeking to a time and redelivery; the stream consumer does not.
        offered =
          Keyword.drop(
            [start_timestamp: 1_000, redelivery_interval: 1_000, chunk_cleanup_interval: nil, startup_jitter_ms: 10],
            Keyword.keys(Options.refused(unquote(type)))
          )

        opts =
          validate!(
            @scalable ++
              [name: :orders, flow_policy: {Flow, :grant_fixed, [self(), 10]}, schema: [type: :String]] ++ offered
          )

        for {key, _value} <- Options.decided(unquote(type)), do: refute(Keyword.has_key?(opts, key))
        assert Options.validate!(opts) == opts
      end

      test "starts with what it decides" do
        opts = @scalable |> validate!() |> Options.to_worker_options()

        for {key, value} <- Options.decided(unquote(type)), do: assert(opts[key] == value)
        assert opts[:consumer_type] == unquote(type)
      end

      test "checks across options as any consumer does" do
        assert_raise ArgumentError, ~r/never receives a message/, fn -> validate!(@scalable ++ [flow_initial: 0]) end
      end
    end
  end

  test "a queue consumer reads a shared, durable subscription and acknowledges each message, a stream consumer its assignment, cumulatively" do
    scalable = [durable: true, read_compacted: false, partition_discovery_interval_ms: false]

    assert Enum.sort(Options.decided(:queue)) ==
             Enum.sort([subscription_type: :shared, ack_type: :individual] ++ scalable)

    assert Enum.sort(Options.decided(:stream)) ==
             Enum.sort([subscription_type: :assigned, ack_type: :cumulative] ++ scalable)

    assert Options.decided(:classic) == []
  end

  test "validate!/1 reports a classic consumer's acknowledgement mistake before its topic" do
    assert_raise ArgumentError, ~r/ack_type: :cumulative is not supported/, fn ->
      validate!(topic: "topic://public/default/t", ack_type: :cumulative)
    end
  end

  test "validate!/1 reports a scalable consumer's topic before its flow mistake" do
    assert_raise ArgumentError, ~r/consumes scalable topics/, fn ->
      validate!(topic: "persistent://public/default/t", consumer_type: :stream, flow_initial: 0)
    end
  end

  test "validate!/1 lets a queue consumer take a regular topic, with or without its scheme" do
    for topic <- ["persistent://public/default/t", "public/default/t", "t"] do
      assert validate!(topic: topic, consumer_type: :queue)[:topic] == topic
    end
  end

  test "validate!/1 refuses one partition of a regular topic for a queue consumer" do
    assert_raise ArgumentError, ~r/a whole regular topic, not one of its partitions/, fn ->
      validate!(topic: "persistent://public/default/t-partition-0", consumer_type: :queue)
    end

    # Pulsar reads a partition index without leading zeros only.
    assert validate!(topic: "persistent://public/default/t-partition-01", consumer_type: :queue)
  end

  test "validate!/1 refuses a non-persistent topic for a queue consumer" do
    assert_raise ArgumentError, ~r/cannot consume a non-persistent topic/, fn ->
      validate!(topic: "non-persistent://public/default/t", consumer_type: :queue)
    end
  end

  test "validate!/1 refuses a topic that is not scalable for a stream consumer" do
    assert_raise ArgumentError, ~r/consumes scalable topics \(topic:\/\/\)/, fn ->
      validate!(topic: "persistent://public/default/t", consumer_type: :stream)
    end
  end
end
