defmodule Pulsar.Producer.Options do
  @moduledoc false

  alias Pulsar.Hash

  @schema [
    topic: [
      type: :string,
      required: true,
      doc: "Topic to publish to."
    ],
    producer_type: [
      type: {:in, [:classic, :scalable]},
      type_doc: "`:classic | :scalable`",
      default: :classic,
      doc: """
      How the producer publishes. `:classic` publishes to each partition of a topic, or to a
      non-partitioned one. `:scalable` publishes to a Pulsar 5 scalable topic (`topic://`), which
      needs it. Given for a regular `persistent://` topic, or one without a scheme, it publishes
      to it through the scalable path, so that it keeps publishing when the topic is migrated to a
      scalable one: see [Migrating Regular Topics](scalable_topics.md#migrating-regular-topics).
      """
    ],
    client: [
      type: :atom,
      default: :default,
      doc: "Client the producer belongs to."
    ],
    name: [
      type: {:or, [:string, :atom]},
      doc: """
      Local registration name. Defaults to `"<topic>-producer"`. The default broker
      name includes a suffix unique to the client. That identity is reused when the
      producer is restarted or recreated under the same client.

      Set an explicit name to keep the broker identity across client restarts for
      deduplication. Use a different explicit name for each concurrent producer on the
      same topic, including producers on other nodes.
      """
    ],
    access_mode: [
      type: {:in, [:shared, :exclusive, :wait_for_exclusive, :exclusive_with_fencing]},
      default: :shared,
      doc: """
      How the topic is shared with other producers. `:shared` allows several.
      `:exclusive` is refused while another producer is connected, and asks again with backoff.
      `:wait_for_exclusive` queues until the topic is free, and queues again when a fencing
      producer clears the queue. `:exclusive_with_fencing` evicts whoever holds it. A producer the
      broker fences off because a newer one has had the topic since fails every send and stops
      asking for the topic.
      """
    ],
    compression: [
      type: {:custom, __MODULE__, :validate_compression, []},
      type_doc: "`:none | :lz4 | :zlib | :snappy | :zstd | {:zstd, keyword()}`",
      default: :none,
      doc: """
      Compression applied to the payload. For zstd, use `:zstd` or
      `{:zstd, level: n}`. Levels range from `-22` to `22`; the default is `3`.
      """
    ],
    hashing_scheme: [
      type: {:in, Hash.schemes()},
      default: Hash.default_scheme(),
      doc: """
      How a message's `:partition_key` is hashed to pick a partition of a partitioned topic.

      `:murmur3_32` is implemented identically by every Pulsar client, so keys co-locate with
      producers in other languages. `:java_string_hash` matches what the Java and Go clients
      use when left at their own default.

      `:phash2_legacy` is the non-standard `:erlang.phash2/2` routing used before 3.0. No
      other client can reproduce it, so it is only for upgrading a partitioned topic without
      remapping keys mid-flight: keeping a key's existing partition preserves its ordering,
      which switching schemes breaks until the old partition drains. Prefer draining and
      moving to `:murmur3_32`.
      """
    ],
    batch_enabled: [
      type: :boolean,
      default: false,
      doc: """
      Collect messages and publish them together. A message sent with `:deliver_at_time` or
      `:deliver_after` goes on its own, since the broker delays whole entries.
      """
    ],
    batch_size: [
      type: :pos_integer,
      default: 100,
      doc: "Messages to collect before flushing a batch. Only used when batching."
    ],
    batch_max_bytes: [
      type: {:custom, __MODULE__, :validate_limit, []},
      type_doc: "`t:pos_integer/0`, `false` or `nil`",
      default: 131_072,
      doc: """
      Payload bytes to collect before flushing a batch, counted uncompressed, as the Java client
      counts them. Only used when batching.

      A message that would take the batch past this flushes the batch first, and starts the
      next one; one larger than this on its own is published as a batch of one. `false` bounds a
      batch by the broker's limit instead; `nil` is an alias. Either way, an entry the broker
      would refuse once compressed and framed, though its messages could each be published, is
      split rather than refused, so that they are not refused together. The default is the Java
      client's.
      """
    ],
    batch_builder: [
      type: {:in, [:default, :key_based]},
      default: :default,
      doc: """
      How a flushed batch is divided into entries. Only used when batching.

      `:default` publishes it as one entry, under the key of its first message. `:key_based`
      publishes one entry per key, so a `:key_shared` subscription dispatches every message on
      its own key. It regroups the batch — order holds within a key, not across them — and
      suits a small key space: `:batch_size` caps the whole batch, so mostly unique keys leave
      an entry per message and batching only adds overhead.

      A scalable producer batches by entry bucket instead, and takes only `:default`: see the
      [Scalable Topics](scalable_topics.md) guide.
      """
    ],
    flush_interval: [
      type: :pos_integer,
      default: 10,
      doc: "Milliseconds between batch flushes. Only used when batching."
    ],
    chunking_enabled: [
      type: :boolean,
      default: false,
      doc: """
      Split payloads larger than `:max_message_size` across several messages. Cannot be
      combined with `:batch_enabled`. A payload is compressed before it is measured, so
      one that compresses below the limit is sent whole.
      """
    ],
    send_timeout: [
      type: {:custom, __MODULE__, :validate_limit, []},
      type_doc: "`t:pos_integer/0`, `false` or `nil`",
      default: 30_000,
      doc: """
      Milliseconds a send may wait before its caller is answered `{:error, :send_timeout}`,
      counted from when the producer takes it rather than from when it reaches the broker.
      `false` waits indefinitely; `nil` is an alias.

      Leave it on unless something else bounds the wait: an unacknowledged send otherwise holds
      its caller, and its place in `:max_pending_messages`, until the producer restarts. Keep
      `:flush_interval` well below it.
      """
    ],
    max_pending_messages: [
      type: {:custom, __MODULE__, :validate_limit, []},
      type_doc: "`t:pos_integer/0`, `false` or `nil`",
      default: 1000,
      doc: """
      How many sends a producer will carry before refusing more with
      `{:error, :producer_queue_full}`. `false` removes the limit; `nil` is an alias.

      Counts every send taken and not yet answered, waiting to be batched or waiting for a
      receipt. A chunked message counts once, however many frames carry it, so a producer
      chunking large payloads tracks more frames than this bounds.

      On a scalable topic each segment's producer has this limit. A send already taken is never
      refused for it, so a segment that replaces another can carry more until it has answered
      what moved to it. See the [Scalable Topics](scalable_topics.md) guide.
      """
    ],
    max_message_size: [
      type: :pos_integer,
      default: 5_242_880,
      doc: """
      Largest chunk payload to send, in bytes. Only used when chunking. Capped by the limit
      the broker advertises when the producer connects, minus the metadata each chunk carries.
      """
    ],
    schema: [
      type: :keyword_list,
      doc: """
      Schema to register with the topic, as `[type: atom, definition: term]`. See
      `Pulsar.Schema`.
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
        "Delay before a producer connects. A broker that is not connected yet is retried, so this is only needed to stagger a large number of restarts."
    ],
    startup_jitter_ms: [
      type: :non_neg_integer,
      default: 0,
      doc: "Random extra delay on top of `:startup_delay_ms`, to spread out restarts."
    ]
  ]

  @zstd_schema [level: [type: {:in, -22..22}, default: 3]]

  @codecs [:none, :lz4, :zlib, :snappy, :zstd]

  @spec schema() :: keyword()
  def schema, do: @schema

  @spec docs() :: String.t()
  def docs, do: NimbleOptions.docs(@schema)

  @doc """
  Validates producer options.
  """
  @spec validate!(keyword()) :: keyword()
  def validate!(opts) do
    with {:ok, opts} <- opts |> NimbleOptions.validate!(@schema) |> validate_chunking(),
         {:ok, opts} <- validate_topic(opts) do
      opts
    else
      {:error, error} -> raise error
    end
  end

  @spec validate(keyword()) :: {:ok, keyword()} | {:error, NimbleOptions.ValidationError.t()}
  def validate(opts) do
    with {:ok, opts} <- NimbleOptions.validate(opts, @schema),
         {:ok, opts} <- validate_chunking(opts) do
      validate_topic(opts)
    end
  end

  defp validate_topic(opts) do
    topic = Keyword.fetch!(opts, :topic)

    if Pulsar.Topic.segment?(topic),
      do:
        refuse(:topic, topic, "a segment topic (segment://) belongs to a scalable topic: publish to that topic:// topic"),
      else: validate_type(opts, topic, Pulsar.Topic.scalable?(topic), Keyword.fetch!(opts, :producer_type))
  end

  defp validate_type(_opts, _topic, true = _scalable?, :classic) do
    refuse(:producer_type, :classic, "a scalable topic (topic://) is published to with producer_type: :scalable")
  end

  defp validate_type(opts, _topic, true, :scalable), do: validate_scalable(opts)

  defp validate_type(opts, topic, false, :scalable) do
    with {:ok, opts} <- validate_regular(opts, topic), do: validate_scalable(opts)
  end

  defp validate_type(opts, _topic, false, :classic), do: {:ok, opts}

  defp validate_regular(opts, topic) do
    cond do
      String.starts_with?(topic, "non-persistent://") ->
        refuse(:topic, topic, "a non-persistent topic has no scalable form: leave out producer_type: :scalable")

      Regex.match?(~r/-partition-(0|[1-9]\d*)$/, topic) ->
        refuse(:topic, topic, "a scalable producer publishes to a whole regular topic, not one of its partitions")

      true ->
        {:ok, opts}
    end
  end

  # A scalable topic has its own producer on each segment, which an exclusive access mode would make
  # one producer per segment rather than per topic. The chunks of a message without a key would fall
  # in different entry buckets, so a stream consumer could not put them back together. A regular
  # topic is routed by the broker's layout too, as its partitioned producers route it.
  defp validate_scalable(opts) do
    cond do
      opts[:hashing_scheme] != Hash.default_scheme() ->
        refuse(:hashing_scheme, opts[:hashing_scheme], "a scalable producer routes keys by the topic's own hash")

      opts[:access_mode] != :shared ->
        refuse(:access_mode, opts[:access_mode], "a scalable producer publishes with :shared access only")

      opts[:batch_enabled] and opts[:batch_builder] != :default ->
        refuse(:batch_builder, opts[:batch_builder], "a scalable producer batches by entry bucket")

      opts[:chunking_enabled] ->
        refuse(:chunking_enabled, true, "chunking is not supported by a scalable producer yet")

      true ->
        {:ok, opts}
    end
  end

  defp refuse(key, value, message) do
    {:error, %NimbleOptions.ValidationError{key: key, value: value, message: message}}
  end

  @spec validate_limit(term()) :: {:ok, pos_integer() | false} | {:error, String.t()}
  def validate_limit(limit) when limit in [false, nil], do: {:ok, false}
  def validate_limit(limit) when is_integer(limit) and limit > 0, do: {:ok, limit}
  def validate_limit(other), do: {:error, "expected a positive integer, false or nil, got: #{inspect(other)}"}

  @spec validate_compression(term()) :: {:ok, term()} | {:error, String.t()}
  def validate_compression(:zstd), do: validate_compression({:zstd, []})
  def validate_compression(codec) when codec in @codecs, do: {:ok, codec}

  def validate_compression({:zstd, opts}) when is_list(opts) do
    if Keyword.keyword?(opts) do
      case NimbleOptions.validate(opts, @zstd_schema) do
        {:ok, opts} -> {:ok, {:zstd, opts}}
        {:error, error} -> {:error, "invalid :zstd options, " <> Exception.message(error)}
      end
    else
      {:error, "expected :zstd options to be a keyword list, got: #{inspect(opts)}"}
    end
  end

  def validate_compression(other) do
    {:error, "expected one of #{inspect(@codecs)} or a {:zstd, options} tuple, got: #{inspect(other)}"}
  end

  defp validate_chunking(opts) do
    if opts[:batch_enabled] and opts[:chunking_enabled] do
      {:error,
       %NimbleOptions.ValidationError{
         key: :chunking_enabled,
         value: true,
         message: "invalid value for :chunking_enabled option: cannot be enabled together with :batch_enabled"
       }}
    else
      {:ok, opts}
    end
  end
end
