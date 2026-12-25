defmodule Pulsar.Producer.OptionsTest do
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Options

  @required [topic: "t"]

  defp validate!(opts), do: Options.validate!(Keyword.merge(@required, opts))

  describe "validate!/1" do
    test "applies defaults for options that have one" do
      opts = validate!([])

      assert opts[:client] == :default
      assert opts[:access_mode] == :shared
      assert opts[:compression] == :none
      assert opts[:batch_enabled] == false
      assert opts[:batch_max_bytes] == 131_072
      assert opts[:hashing_scheme] == :murmur3_32
    end

    test "accepts every codec, with zstd options" do
      for codec <- [:none, :lz4, :zlib, :snappy] do
        assert validate!(compression: codec)[:compression] == codec
      end

      assert validate!(compression: :zstd)[:compression] == {:zstd, [level: 3]}

      assert validate!(compression: {:zstd, level: 1})[:compression] == {:zstd, [level: 1]}
      assert validate!(compression: {:zstd, []})[:compression] == {:zstd, [level: 3]}
    end

    test "accepts OTP's documented zstd levels, including zero and both boundaries" do
      for level <- [-22, -7, -1, 0, 1, 3, 22] do
        assert validate!(compression: {:zstd, level: level})[:compression] == {:zstd, [level: level]}
      end
    end

    test "rejects invalid codecs, options, and levels outside OTP's documented range" do
      for compression <- [
            :gzip,
            {:lz4, level: 1},
            {:zstd, level: 23},
            {:zstd, level: -23},
            {:zstd, level: -131_072},
            {:zstd, levl: 3},
            {:zstd, [3]}
          ] do
        assert_raise NimbleOptions.ValidationError, ~r/:compression/, fn ->
          validate!(compression: compression)
        end
      end
    end

    test "accepts every hashing scheme" do
      for scheme <- Pulsar.Hash.schemes() do
        assert validate!(hashing_scheme: scheme)[:hashing_scheme] == scheme
      end
    end

    test "rejects an unknown hashing scheme rather than falling back to the default" do
      assert_raise NimbleOptions.ValidationError, ~r/:hashing_scheme/, fn ->
        validate!(hashing_scheme: :murmur2)
      end
    end

    test "defaults the startup delays and partition discovery" do
      opts = validate!([])

      assert opts[:startup_delay_ms] == 0
      assert opts[:startup_jitter_ms] == 0
      assert opts[:partition_discovery_interval_ms] == 60_000
    end

    test "accepts a name as either a string or an atom" do
      assert validate!(name: "a-producer")[:name] == "a-producer"
      assert validate!(name: :a_producer)[:name] == :a_producer
    end

    test "rejects an unknown access mode" do
      assert_raise NimbleOptions.ValidationError, ~r/:access_mode/, fn ->
        validate!(access_mode: :Whatever)
      end
    end

    test "rejects the removed producer count option" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options.*:producer_count/, fn ->
        validate!(producer_count: 2)
      end
    end

    test "accepts false to disable partition discovery" do
      assert validate!(partition_discovery_interval_ms: false)[:partition_discovery_interval_ms] == false
      assert validate!(partition_discovery_interval_ms: 5_000)[:partition_discovery_interval_ms] == 5_000
    end

    test "accepts false, and nil as its alias, to turn a limit off" do
      for option <- [:send_timeout, :max_pending_messages, :batch_max_bytes] do
        assert validate!([{option, 5}])[option] == 5
        assert validate!([{option, false}])[option] == false
        assert validate!([{option, nil}])[option] == false

        assert_raise NimbleOptions.ValidationError,
                     "invalid value for :#{option} option: expected a positive integer, false or nil, got: 0",
                     fn -> validate!([{option, 0}]) end
      end
    end

    test "rejects chunking together with batching" do
      assert_raise NimbleOptions.ValidationError, ~r/:chunking_enabled.*:batch_enabled/, fn ->
        validate!(batch_enabled: true, chunking_enabled: true)
      end
    end

    test "accepts chunking and batching on their own" do
      assert validate!(chunking_enabled: true)[:chunking_enabled] == true
      assert validate!(batch_enabled: true)[:batch_enabled] == true
    end

    test "rejects unknown options" do
      assert_raise NimbleOptions.ValidationError, ~r/unknown options.*:batch_sze.*:nonsense/, fn ->
        validate!(batch_sze: 10, nonsense: true)
      end
    end
  end

  describe "a scalable topic" do
    @scalable Keyword.merge(@required, topic: "topic://public/default/t", producer_type: :scalable)

    test "is accepted with the defaults" do
      assert {:ok, opts} = Options.validate(@scalable)
      assert opts[:topic] == "topic://public/default/t"
    end

    test "is accepted with batching" do
      assert {:ok, opts} = Options.validate(Keyword.put(@scalable, :batch_enabled, true))
      assert opts[:batch_enabled]
    end

    test "refuses a batch builder only when batching" do
      opts = Keyword.put(@scalable, :batch_builder, :key_based)
      assert {:ok, _opts} = Options.validate(opts)

      assert {:error, %NimbleOptions.ValidationError{key: :batch_builder, message: message}} =
               Options.validate(Keyword.put(opts, :batch_enabled, true))

      assert message =~ "batches by entry bucket"
    end

    test "refuses what it decides itself or cannot support yet" do
      for {key, value, message} <- [
            {:hashing_scheme, :java_string_hash, ~r/routes keys by the topic's own hash/},
            {:access_mode, :exclusive, ~r/with :shared access only/},
            {:chunking_enabled, true, ~r/chunking is not supported by a scalable producer/}
          ] do
        opts = Keyword.put(@scalable, key, value)
        assert_raise NimbleOptions.ValidationError, message, fn -> Options.validate!(opts) end
        assert {:error, %NimbleOptions.ValidationError{key: ^key}} = Options.validate(opts)
      end
    end

    test "refuses a classic producer, given or by default" do
      for opts <- [Keyword.put(@scalable, :producer_type, :classic), Keyword.delete(@scalable, :producer_type)] do
        assert {:error, %NimbleOptions.ValidationError{key: :producer_type, message: message}} = Options.validate(opts)
        assert message =~ "producer_type: :scalable"
      end
    end

    test "refuses one of its segments" do
      opts = Keyword.put(@required, :topic, "segment://public/default/t/0000-ffff-0")

      assert_raise NimbleOptions.ValidationError, ~r/belongs to a scalable topic/, fn -> Options.validate!(opts) end
      assert {:error, %NimbleOptions.ValidationError{key: :topic}} = Options.validate(opts)
    end
  end

  describe "a regular topic" do
    test "is published to by a classic producer unless told otherwise" do
      assert {:ok, opts} = Options.validate(Keyword.put(@required, :topic, "persistent://public/default/t"))
      assert opts[:producer_type] == :classic
    end

    test "is published to through the scalable path with producer_type: :scalable, by its rules" do
      for topic <- ["persistent://public/default/t", "public/default/t", "t-partition-01"] do
        opts = Keyword.merge(@required, topic: topic, producer_type: :scalable)
        assert {:ok, validated} = Options.validate(opts)
        assert validated[:producer_type] == :scalable
      end

      opts = Keyword.merge(@required, topic: "persistent://public/default/t", producer_type: :scalable)

      assert {:error, %NimbleOptions.ValidationError{key: :hashing_scheme}} =
               Options.validate(Keyword.put(opts, :hashing_scheme, :java_string_hash))
    end

    test "refuses a scalable producer of a partition or a non-persistent topic" do
      for {topic, message} <- [
            {"persistent://public/default/t-partition-0", ~r/not one of its partitions/},
            {"non-persistent://public/default/t", ~r/has no scalable form/}
          ] do
        opts = Keyword.merge(@required, topic: topic, producer_type: :scalable)
        assert_raise NimbleOptions.ValidationError, message, fn -> Options.validate!(opts) end
      end
    end
  end
end
