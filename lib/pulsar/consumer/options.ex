defmodule Pulsar.Consumer.Options do
  @moduledoc false

  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Producer.Options, as: ProducerOptions

  # What a queue or stream consumer decides for itself, and the consumer options it does not
  # offer. A queue consumer reads every segment on a shared, durable subscription and
  # acknowledges each message on its own, and it follows the layout over a session, so there is
  # nothing to poll. A stream consumer reads its assigned segments in order and acknowledges
  # cumulatively.
  @queue_decided [
    subscription_type: :shared,
    ack_type: :individual,
    durable: true,
    read_compacted: false,
    partition_discovery_interval_ms: false
  ]

  @queue_refused [
    start_message_id: "a message id names a position in one segment only; use :start_timestamp or :initial_position"
  ]

  @decided %{
    classic: [],
    queue: @queue_decided,
    stream: Keyword.merge(@queue_decided, subscription_type: :assigned, ack_type: :cumulative)
  }

  @refused %{
    classic: [],
    queue: @queue_refused,
    stream:
      Keyword.merge(@queue_refused,
        dead_letter_policy: "diverting a message would take it out of its key's order, which is not supported yet",
        start_message_id: "a message id names a position in one segment only; use :initial_position",
        start_timestamp: "seeking a segment cursor on attachment can rewind a live stream subscription",
        ack_buffer_size: "stream consumers track acknowledgement receipts",
        ack_flush_interval_ms: "stream consumers track acknowledgement receipts",
        redelivery_interval: "negative acknowledgement can reorder deliveries on an ordered stream"
      )
  }

  @schema [
    topic: [
      type: :string,
      required: true,
      doc: """
      Topic to subscribe to: a `persistent://` or `non-persistent://` topic for a `:classic`
      consumer, a Pulsar 5 scalable topic (`topic://`) for a `:queue` or `:stream` one. A
      `:queue` consumer also takes a whole regular topic, `persistent://` or without a scheme,
      to consume it through the scalable path before and after it is migrated.
      """
    ],
    consumer_type: [
      type: {:in, [:classic, :queue, :stream]},
      default: :classic,
      doc: """
      How the consumer subscribes. `:classic` subscribes to each partition of a topic, or to a
      non-partitioned topic. `:queue` and `:stream` consume a scalable topic: a queue consumer
      reads every segment in no particular order, and a stream consumer reads the segments the
      broker assigns it in key order. A queue consumer can also consume a regular topic that is
      to be migrated to a scalable one. See [Consumer types](#module-consumer-types).
      """
    ],
    subscription_name: [
      type: :string,
      required: true,
      doc: "Name of the subscription."
    ],
    callback_module: [
      type: :atom,
      required: true,
      doc: "Module implementing `Pulsar.Consumer.Callback`."
    ],
    client: [
      type: :atom,
      default: :default,
      doc: "Client the consumer belongs to."
    ],
    name: [
      type: {:or, [:string, :atom]},
      doc: """
      Name the logical consumer is registered under. Defaults to
      `"<topic>-<subscription_name>"`. Its worker keeps the broker-visible `-1` suffix;
      partition workers put their partition suffix before it. Each segment's worker of a queue
      or stream consumer is named after it.
      """
    ],
    subscription_type: [
      type: {:in, [:exclusive, :shared, :failover, :key_shared]},
      default: :shared,
      doc: "How the subscription is shared between `:classic` consumers."
    ],
    init_args: [
      type: :any,
      default: [],
      doc: "Passed to the callback module's `init/1`."
    ],
    flow_policy: [
      type: {:custom, __MODULE__, :validate_flow_policy, []},
      default: :auto,
      doc: """
      What refills permits once the consumer is running. `:auto` grants `:flow_refill`, plus any
      permits a batch overdrew, whenever outstanding permits reach `:flow_threshold`. A
      `{module, function, args}` decides for itself; see `Pulsar.Consumer` for what it is
      passed, what it may answer, and what it cannot do.
      """
    ],
    flow_initial: [
      type: {:in, 0..0x7FFFFFFF},
      default: 100,
      doc: """
      Permits granted to the broker when a consumer subscribes, under either policy, at most
      2,147,483,647. Every worker instance grants them, so a replacement comes back with its
      window rather than waiting to be given one.
      """
    ],
    flow_threshold: [
      type: :non_neg_integer,
      default: 50,
      doc: "Outstanding permits at which the default `:auto` policy requests more."
    ],
    flow_refill: [
      type: {:in, 0..0x7FFFFFFF},
      default: 50,
      doc: """
      Permits requested by each refill the default `:auto` policy makes, on top of any a batch
      overdrew, up to 2,147,483,647 in all.
      """
    ],
    initial_position: [
      type: {:in, [:earliest, :latest]},
      default: :latest,
      doc: "Where a new subscription starts reading."
    ],
    start_message_id: [
      type: {:tuple, [:non_neg_integer, :non_neg_integer]},
      doc: """
      Seek to a `{ledger_id, entry_id}` before reading. A durable subscription is sought
      once, so a worker that restarts resumes from its cursor.
      """
    ],
    start_timestamp: [
      type: :non_neg_integer,
      doc: """
      Seek to a publish time, in milliseconds since the epoch, before reading. A durable
      subscription is sought once, so a worker that restarts resumes from its cursor.
      """
    ],
    durable: [
      type: :boolean,
      default: true,
      doc: "Whether the broker persists the subscription's position."
    ],
    read_compacted: [
      type: :boolean,
      default: false,
      doc: """
      Read only the latest value per key from a compacted topic. When enabled, messages
      compaction has replaced are filtered out of a batch rather than delivered. When disabled,
      the consumer can receive the original history, including superseded values.
      """
    ],
    force_create_topic: [
      type: :boolean,
      default: true,
      doc: """
      Create the topic if it does not exist, subject to the broker's auto-creation policy. A
      queue or stream consumer never creates segment topics. A queue consumer of a regular topic
      creates it as a non-partitioned topic.
      """
    ],
    ack_type: [
      type: {:in, [:individual, :cumulative]},
      default: :individual,
      doc: """
      What an acknowledgement covers. `:individual` acknowledges the messages it names.
      `:cumulative` acknowledges everything up to and including the furthest one. When one
      acknowledgement call names several messages, only that furthest target is sent.

      **Only `:exclusive` and `:failover` subscriptions may ack cumulatively**, since a shared
      subscription has no single cursor to move; the broker rejects it otherwise, so this is
      refused at startup instead.

      Cumulative acknowledgement covers messages that were never acked, and a nacked message
      the cursor passes is acknowledged along with the rest.

      Cumulative acknowledgement and batch-index acknowledgement are independent. When a
      cumulative ack stops part-way through a batch, `:batch_index_ack_enabled: true` lets it
      move into the entry and retain the later messages for redelivery. With the flag off, it
      stops at the previous entry instead and the batch is redelivered whole. Classic and queue
      workers also stop there when the batch's index set could exceed the broker's size limit.
      """
    ],
    ack_buffer_size: [
      type: {:in, 1..10_000},
      default: 100,
      doc: """
      Number of distinct entries that triggers a flush on classic and queue workers.
      A producer batch counts once. Cumulative ACKs keep only the furthest cursor.
      The worker processes an entire `ack/2` list before checking the threshold.
      Set to `1` to flush each call immediately.
      """
    ],
    ack_flush_interval_ms: [
      type: {:in, 1..0xFFFFFFFF},
      default: 100,
      doc: """
      Milliseconds from the first pending acknowledgement until the worker is asked to flush.
      A busy worker can take longer. Increasing the interval can increase redelivery after a crash.
      """
    ],
    batch_index_ack_enabled: [
      type: :boolean,
      default: false,
      doc: """
      Tell the broker which messages of a batch an ack covers. For individual acks this tracks
      each acknowledged message; for cumulative acks it tracks the acknowledged prefix through
      the target. Redelivery can then return only the messages still outstanding instead of the
      whole entry. This option is independent of `:ack_type`.

      The buffer combines updates to the same entry. If a batch's index set might exceed the
      broker's size limit, classic and queue workers acknowledge only whole entries for
      that batch.

      **Requires `acknowledgmentAtBatchIndexLevelEnabled=true` on the broker.** Without it the
      broker ignores the set and acknowledges the whole entry, losing the messages batched
      alongside the acked one. Nothing in the protocol reports the setting, so this cannot be
      detected: Pulsar's shipped `broker.conf` enables it, `standalone.conf` does not.
      """
    ],
    redelivery_interval: [
      type: :pos_integer,
      doc: """
      Milliseconds between redelivery requests for negatively acknowledged messages.
      Absent by default, in which case they are not redelivered and a nacked message from a
      batch leaves its entry unacknowledged until it is acked or the consumer restarts.
      """
    ],
    dead_letter_policy: [
      type: :keyword_list,
      keys: [
        max_redelivery: [
          type: :pos_integer,
          required: true,
          doc: "Deliveries to attempt before diverting the message."
        ],
        topic: [
          type: :string,
          doc: """
          Topic to divert to. Defaults to `"<topic>-<subscription>-DLQ"`. A scalable topic
          (`topic://`) is published to through the scalable path.
          """
        ],
        producer: [
          type: {:custom, DeadLetter, :validate_producer_options, []},
          doc: """
          Options for the producer that publishes to the dead letter topic, such as
          `:compression` or `:batch_enabled`. Takes `Pulsar.Producer`'s defaults otherwise.
          Its `:topic`, `:client` and `:name` come from the consumer and cannot be set here.
          """
        ]
      ],
      doc: """
      Diverts a message to another topic once it has been redelivered too often.
      Omit it entirely for no dead letter topic.

      The producer this needs runs under the consumer, so it restarts on its own. A dead letter
      topic that is unavailable leaves the message unacknowledged and restarts the worker that
      diverts it: see the [guide](dead_letter_policies.md). A partitioned consumer diverts every partition into one dead letter topic,
      and a queue consumer every segment. A stream consumer does not offer it.

      A diverted message keeps its key, ordering key, properties and event time, and gains
      `REAL_TOPIC`, `REAL_SUBSCRIPTION` and `ORIGIN_MESSAGE_ID` properties naming where it came
      from.

      A batch diverts as one entry, so if any message in it fails to publish the entry is
      redelivered and the rest are diverted a second time. Deduplicate on `ORIGIN_MESSAGE_ID`
      if that matters.

      Diverting replaces delivery rather than accompanying it, so neither
      `c:Pulsar.Consumer.Callback.handle_message/2` nor
      `c:Pulsar.Consumer.Callback.handle_invalid_message/2` is called for a message that
      reaches the threshold.
      """
    ],
    max_pending_chunked_messages: [
      type: :pos_integer,
      default: 10,
      doc: "Incomplete chunked messages to hold before evicting the oldest."
    ],
    expire_incomplete_chunked_message_after: [
      type: :pos_integer,
      default: 60_000,
      doc: "Milliseconds before an incomplete chunked message is given up on."
    ],
    chunk_cleanup_interval: [
      type: {:or, [:pos_integer, {:in, [false, nil]}]},
      default: 30_000,
      doc: """
      Milliseconds between sweeps for expired chunked messages. `false` disables the
      sweep, leaving incomplete chunks to accumulate until the consumer restarts;
      `nil` is accepted as an alias for `false`.
      """
    ],
    schema: [
      type: :keyword_list,
      doc: """
      Schema to register with the subscription, as `[type: atom, definition: term]`.
      See `Pulsar.Schema`.
      """
    ],
    partition_discovery_interval_ms: [
      type: {:or, [:pos_integer, {:in, [false]}]},
      default: 60_000,
      doc: """
      For a partitioned topic, how often to look for partitions added since startup.
      `false` disables later metadata checks, but not initial topic discovery.
      """
    ],
    startup_delay_ms: [
      type: :non_neg_integer,
      default: 0,
      doc:
        "Delay before a consumer subscribes. A broker that is not connected yet is retried, so this is only needed to stagger a large number of restarts."
    ],
    startup_jitter_ms: [
      type: :non_neg_integer,
      default: 0,
      doc: "Random extra delay on top of `:startup_delay_ms`, to spread out restarts."
    ]
  ]

  # Each type validates against the options it offers, so validated options validate to
  # themselves again: what a type decides is added only when it starts.
  @schemas Map.new(@decided, fn {type, decided} ->
             {type, Keyword.drop(@schema, Keyword.keys(decided) ++ Keyword.keys(@refused[type]))}
           end)

  @type consumer_type :: :classic | :queue | :stream

  @spec docs() :: String.t()
  def docs, do: NimbleOptions.docs(@schema)

  @doc """
  What each scalable consumer type decides for itself and does not offer, as a Markdown list for
  `Pulsar.Consumer`'s documentation.
  """
  @spec type_docs() :: String.t()
  def type_docs do
    Enum.map_join([:queue, :stream], "\n", fn type ->
      "- `#{inspect(type)}` decides #{option_names(decided(type))}, and does not offer " <>
        "#{option_names(refused(type))}."
    end)
  end

  defp option_names(options), do: Enum.map_join(options, ", ", fn {key, _value} -> "`#{inspect(key)}`" end)

  @doc """
  The options a consumer of `type` decides for itself, and their values.
  """
  @spec decided(consumer_type()) :: keyword()
  def decided(type), do: Map.fetch!(@decided, type)

  @doc """
  The options a consumer of `type` does not offer, and why.
  """
  @spec refused(consumer_type()) :: keyword()
  def refused(type), do: Map.fetch!(@refused, type)

  @doc """
  Validates consumer options.
  """
  @spec validate!(keyword()) :: keyword()
  def validate!(opts) do
    # Read before validation, to refuse what the type decides or does not offer with a reason.
    # A list that is not keyword options, or an unknown type, is left to NimbleOptions to report.
    type = Keyword.keyword?(opts) && Keyword.get(opts, :consumer_type, :classic)
    if Map.has_key?(@schemas, type), do: refuse_options!(opts, type)

    opts = NimbleOptions.validate!(opts, Map.get(@schemas, type, @schema))
    validate_type!(opts, Keyword.fetch!(opts, :consumer_type))
  end

  defp validate_type!(opts, :classic) do
    opts = opts |> validate_flow!() |> validate_ack_type!()
    validate_topic!(Keyword.fetch!(opts, :topic), :classic)
    validate_dead_letter_topic!(opts)
  end

  defp validate_type!(opts, type) do
    validate_topic!(Keyword.fetch!(opts, :topic), type)
    opts |> validate_flow!() |> validate_dead_letter_topic!()
  end

  @doc """
  The options a validated consumer starts with: its own, and what its type decides.
  """
  @spec to_worker_options(keyword()) :: keyword()
  def to_worker_options(opts), do: Keyword.merge(opts, decided(Keyword.fetch!(opts, :consumer_type)))

  defp refuse_options!(opts, type) do
    decided = decided(type)
    refused = refused(type)

    Enum.each(opts, fn {key, _value} ->
      cond do
        Keyword.has_key?(decided, key) ->
          raise ArgumentError, decided_message(type, key, decided[key])

        Keyword.has_key?(refused, key) ->
          raise ArgumentError, "#{inspect(key)} is not supported by a #{type} consumer: #{refused[key]}"

        true ->
          :ok
      end
    end)
  end

  defp decided_message(:stream, :subscription_type, :assigned) do
    ":subscription_type is decided by a stream consumer from the broker's segment assignment"
  end

  defp decided_message(type, key, value) do
    "#{inspect(key)} is decided by a #{type} consumer, which always uses #{inspect(value)}"
  end

  defp validate_topic!(topic, type) do
    if Pulsar.Topic.segment?(topic) do
      raise ArgumentError,
            "a segment topic (segment://) belongs to a scalable topic: consume that topic:// topic " <>
              "with consumer_type: :queue or :stream, got: #{inspect(topic)}"
    end

    validate_topic!(topic, type, Pulsar.Topic.scalable?(topic))
  end

  defp validate_topic!(topic, :classic, true = _scalable?) do
    raise ArgumentError,
          "a scalable topic (topic://) is consumed with consumer_type: :queue or :stream, got: #{inspect(topic)}"
  end

  defp validate_topic!(topic, :stream, false) do
    raise ArgumentError,
          "a stream consumer consumes scalable topics (topic://), got: #{inspect(topic)}. " <>
            "Leave out :consumer_type for other topics."
  end

  defp validate_topic!(topic, :queue, false) do
    cond do
      String.starts_with?(topic, "non-persistent://") ->
        raise ArgumentError,
              "a queue consumer cannot consume a non-persistent topic, which has no scalable form, " <>
                "got: #{inspect(topic)}. Leave out :consumer_type for it."

      Regex.match?(~r/-partition-(0|[1-9]\d*)$/, topic) ->
        raise ArgumentError,
              "a queue consumer consumes a whole regular topic, not one of its partitions, got: #{inspect(topic)}"

      true ->
        :ok
    end
  end

  defp validate_topic!(_topic, _type, _scalable?), do: :ok

  defp validate_flow!(opts) do
    if Keyword.fetch!(opts, :flow_policy) == :auto and Keyword.fetch!(opts, :flow_initial) == 0 do
      raise ArgumentError,
            "flow_policy: :auto with flow_initial: 0 never receives a message: the broker is " <>
              "granted nothing, so no delivery arrives to trigger a refill. Set a positive " <>
              ":flow_initial, or a {module, function, args} policy if permits will come from " <>
              "Pulsar.Consumer.send_flow/3."
    end

    opts
  end

  @cumulative_subscription_types [:exclusive, :failover]

  defp validate_ack_type!(opts) do
    subscription_type = Keyword.fetch!(opts, :subscription_type)

    if Keyword.fetch!(opts, :ack_type) == :cumulative and subscription_type not in @cumulative_subscription_types do
      raise ArgumentError,
            "ack_type: :cumulative is not supported on a #{inspect(subscription_type)} subscription, which " <>
              "has no single cursor to move: the broker rejects the acknowledgement. Use " <>
              ":exclusive or :failover, or ack individually."
    end

    opts
  end

  # Checked against the topic it publishes to and the type that topic decides, which the producer
  # options alone cannot be, so a dead letter producer that would refuse them fails the consumer
  # here rather than as it starts.
  defp validate_dead_letter_topic!(opts) do
    case DeadLetter.topic(opts) do
      nil ->
        opts

      topic ->
        case ProducerOptions.validate(DeadLetter.producer_options(opts)) do
          {:ok, _producer_opts} ->
            opts

          {:error, error} ->
            raise ArgumentError,
                  "the dead letter producer cannot publish to #{inspect(topic)}: #{Exception.message(error)}"
        end
    end
  end

  @spec validate_flow_policy(term()) :: {:ok, term()} | {:error, String.t()}
  def validate_flow_policy(:auto), do: {:ok, :auto}

  # Checked here rather than at the first delivery, where an unloadable policy would take the
  # consumer down once per redelivery.
  def validate_flow_policy({module, function, args} = policy)
      when is_atom(module) and is_atom(function) and is_list(args) do
    if Code.ensure_loaded?(module) and function_exported?(module, function, length(args) + 1) do
      {:ok, policy}
    else
      {:error, "expected #{inspect(module)} to export #{function}/#{length(args) + 1}"}
    end
  end

  def validate_flow_policy(other) do
    {:error, "expected :auto or a {module, function, args} tuple, got: #{inspect(other)}"}
  end
end
