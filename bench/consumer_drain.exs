# Throughput runs from releasing the subscribed consumers to the last callback. ACK wait runs
# from that callback until the broker reports zero backlog. Each combination of batching and
# payload size fills one topic. Every run drains it through a fresh subscription from the start.
# Each invocation cleans up its own topics. Use the printed prefix to identify any topics
# left after an interruption or a failed admin request.
#
# Needs a broker, such as the test cluster (see bench/README.md):
#
#     mix run bench/consumer_drain.exs
#
# The timed runs use the public API. See bench/README.md for comparing revisions.
#
# Options, from the environment:
#
#   * `PULSAR_BENCH_MESSAGES` - messages in each backlog (default 100000)
#   * `PULSAR_BENCH_RUNS` - drains of each scenario (default 5)
#   * `PULSAR_BENCH_PERMITS` - each consumer's flow window, refilled by half whenever half of it is
#     left (default 1000, the Java client's receiver queue)
#   * `PULSAR_BENCH_ACK` - `false` drains without acknowledging, through one consumer on an
#     exclusive subscription, since the broker stops dispatching to a shared subscription's consumer
#     at 50,000 unacknowledged messages (default `true`)
#   * `PULSAR_BENCH_ACK_BUFFER_SIZE` - distinct entries that trigger a flush. Use 1 for
#     immediate ACKs. Leave both ACK buffer options unset to use the client's defaults.
#   * `PULSAR_BENCH_ACK_FLUSH_INTERVAL_MS` - ACK timer in milliseconds. Use 10 to compare
#     a shorter interval with the 100 ms default on clients that support buffering.
#   * `PULSAR_BENCH_CONNECTIONS` - the client's `:connections_per_broker`, from v3.2.0
#   * `PULSAR_BENCH_PROFILE` - `true` adds a separate drain to measure process activity and
#     count ACK frames (default `false`)
#   * `PULSAR_HOST` - the broker (default `pulsar://localhost:6650`)
#   * `PULSAR_ADMIN_URL` - its admin API (default `http://127.0.0.1:8080`)

defmodule Pulsar.Bench.Drain do
  @moduledoc false
  use Pulsar.Consumer.Callback

  @impl true
  def init(state, _context) do
    gate = Process.monitor(state.gate)
    send(state.bench, {:subscribed, state.drain, state.consumer})

    receive do
      {:DOWN, ^gate, :process, _pid, _reason} -> {:ok, state}
    end
  end

  @impl true
  def handle_message(_message, state) do
    if :atomics.add_get(state.handled, 1, 1) == state.backlog do
      send(state.bench, {:drained, System.monotonic_time()})
    end

    if state.ack?, do: {:ok, state}, else: {:noreply, state}
  end
end

defmodule Pulsar.Bench.Profile do
  @moduledoc false

  alias Pulsar.Consumer.Worker

  def count_acks(drain) do
    # Before ACK buffering, send_ack/3 itself sent one frame per call.
    targets = [{Worker, :send_ack_frame, 3}, {Worker, :send_ack, 3}]

    case Enum.find(targets, &(:erlang.trace_pattern(&1, true, [:call_count]) == 1)) do
      nil ->
        {drain.(), "n/a"}

      target ->
        try do
          result = drain.()
          {:call_count, frames} = :erlang.trace_info(target, :call_count)
          {result, frames}
        after
          :erlang.trace_pattern(target, false, [:call_count])
        end
    end
  end

  def start do
    tracer = spawn(fn -> trace(%{}, %{}) end)
    flags = [:running, :monotonic_timestamp, {:tracer, tracer}]
    for pid <- Process.list(), pulsar_module(pid), do: :erlang.trace(pid, true, flags)
    {tracer, System.monotonic_time(:nanosecond)}
  end

  def stop({tracer, started}) do
    :erlang.trace(:all, false, [:running])
    elapsed = System.monotonic_time(:nanosecond) - started
    ref = :erlang.trace_delivered(:all)

    receive do
      {:trace_delivered, :all, ^ref} -> :ok
    end

    send(tracer, {:report, self()})

    receive do
      {:report, busy} ->
        for {pid, time} <- busy, module = pulsar_module(pid), time >= elapsed / 100 do
          {module, time / elapsed}
        end
    end
  end

  def describe(shares) do
    shares
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.sort_by(fn {_module, shares} -> -Enum.max(shares) end)
    |> Enum.map_join(", ", fn {module, shares} ->
      "#{inspect(module)} " <> Enum.map_join(Enum.sort(shares, :desc), " ", &"#{round(&1 * 100)}%")
    end)
  end

  defp pulsar_module(pid) do
    {module, _function, _arity} = :proc_lib.translate_initial_call(pid)

    if String.starts_with?(Atom.to_string(module), "Elixir.Pulsar."), do: module
  end

  defp trace(scheduled_in, busy) do
    receive do
      {:trace_ts, pid, :in, _mfa, at} ->
        trace(Map.put(scheduled_in, pid, at), busy)

      {:trace_ts, pid, :out, _mfa, at} ->
        case Map.pop(scheduled_in, pid) do
          {nil, scheduled_in} -> trace(scheduled_in, busy)
          {since, scheduled_in} -> trace(scheduled_in, Map.update(busy, pid, at - since, &(&1 + at - since)))
        end

      {:report, from} ->
        send(from, {:report, busy})
    end
  end
end

defmodule Pulsar.Bench.ConsumerDrain do
  @moduledoc false

  alias Pulsar.Bench.Profile

  require Logger

  def run do
    run = Base.url_encode64(:crypto.strong_rand_bytes(9), padding: false)

    config = %{
      topic_prefix: "persistent://public/default/bench-drain-#{run}",
      backlog: positive("PULSAR_BENCH_MESSAGES", 100_000),
      runs: positive("PULSAR_BENCH_RUNS", 5),
      permits: positive("PULSAR_BENCH_PERMITS", 1000),
      ack_opts: ack_options(),
      ack?: boolean("PULSAR_BENCH_ACK", true),
      profile?: boolean("PULSAR_BENCH_PROFILE", false),
      admin: System.get_env("PULSAR_ADMIN_URL", "http://127.0.0.1:8080")
    }

    Logger.configure(level: :warning)
    Mix.ensure_application!(:inets)
    {:ok, _apps} = Application.ensure_all_started(:inets)
    {:ok, _client} = Pulsar.Client.start_link(client_opts())

    IO.puts(
      "pulsar #{Application.spec(:pulsar, :vsn)}: draining #{config.backlog} messages, #{ack_mode(config)}, " <>
        "#{config.runs} run(s) per scenario, #{config.permits} permits per consumer"
    )

    IO.puts("Topic prefix: #{config.topic_prefix}")
    IO.puts("Median (min-max) of the runs\n")

    IO.puts(
      String.pad_trailing("scenario", 36) <>
        String.pad_leading("handled msg/s", 28) <> String.pad_leading("ACK wait ms", 26)
    )

    for batched? <- [false, true], payload_size <- [128, 1024], do: bench(config, batched?, payload_size)
  end

  defp ack_mode(%{ack?: false}), do: "not acknowledging"
  defp ack_mode(%{ack_opts: []}), do: "ACKs with client defaults"
  defp ack_mode(%{ack_opts: opts}), do: "ACKs with #{inspect(opts)}"

  defp ack_options do
    Keyword.reject(
      [
        ack_buffer_size: positive("PULSAR_BENCH_ACK_BUFFER_SIZE", nil),
        ack_flush_interval_ms: positive("PULSAR_BENCH_ACK_FLUSH_INTERVAL_MS", nil)
      ],
      fn {_key, value} -> is_nil(value) end
    )
  end

  defp client_opts do
    host = [host: System.get_env("PULSAR_HOST", "pulsar://localhost:6650")]

    case System.get_env("PULSAR_BENCH_CONNECTIONS") do
      nil -> host
      connections -> [connections_per_broker: String.to_integer(connections)] ++ host
    end
  end

  defp bench(config, batched?, payload_size) do
    batching = if batched?, do: "batched", else: "unbatched"
    topic = "#{config.topic_prefix}-#{batching}-#{payload_size}"
    admin(config, :put, topic, "", "")

    try do
      fill(config, topic, payload_size, batched?)

      for consumers <- if(config.ack?, do: [1, 4], else: [1]) do
        {handled, waits} = Enum.unzip(for _run <- 1..config.runs, do: drain(config, topic, consumers, false).metrics)

        IO.puts(
          String.pad_trailing("#{batching}, #{payload_size} B, #{consumers} consumer(s)", 36) <>
            String.pad_leading(summary(handled), 28) <> String.pad_leading(summary(waits), 26)
        )

        if config.profile? do
          {%{profile: profile}, frames} = Profile.count_acks(fn -> drain(config, topic, consumers, true) end)
          IO.puts("  busy: #{Profile.describe(profile)}  ACK frames: #{frames}")
        end
      end
    catch
      kind, reason ->
        stacktrace = __STACKTRACE__

        # Stop any resources left running by the failed scenario before they can recreate its topic.
        :ok = Pulsar.Client.stop(:default, timeout: :infinity)

        try do
          admin(config, :delete, topic, "?force=true")
        rescue
          error -> Logger.warning(Exception.message(error))
        end

        :erlang.raise(kind, reason, stacktrace)
    else
      _result ->
        admin(config, :delete, topic, "?force=true")
    end
  end

  defp fill(config, topic, payload_size, batched?) do
    {:ok, producer} = Pulsar.Producer.start(topic, batch_enabled: batched?)
    :ok = Pulsar.Producer.await_ready(producer, timeout: 60_000)
    # The broker may delete what no subscription still needs.
    admin(config, :put, topic, "/subscription/keep", "")
    payload = :binary.copy("x", payload_size)

    # Below the producer's 1000 pending sends, so none is refused for a full queue.
    1..config.backlog
    |> Stream.chunk_every(500)
    |> Enum.each(fn chunk ->
      chunk
      |> Enum.map(fn _ ->
        {:ok, ref} = Pulsar.Producer.send_async(producer, payload)
        ref
      end)
      |> Enum.each(&({:ok, _id} = Pulsar.Producer.await(&1)))
    end)

    :ok = Pulsar.Producer.stop(producer)
  end

  defp drain(config, topic, consumers, profile?) do
    subscription = "drain-#{System.unique_integer([:positive])}"
    drain = make_ref()
    handled = :atomics.new(1, [])
    gate = spawn_link(fn -> receive(do: (:release -> :ok)) end)

    state = %{
      drain: drain,
      handled: handled,
      gate: gate,
      backlog: config.backlog,
      bench: self(),
      ack?: config.ack?
    }

    {roots, tracing, started} =
      try do
        roots =
          for consumer <- 1..consumers do
            opts = [
              name: "#{subscription}-#{consumer}",
              subscription_type: if(config.ack?, do: :shared, else: :exclusive),
              initial_position: :earliest,
              force_create_topic: false,
              flow_initial: config.permits,
              flow_threshold: div(config.permits, 2),
              flow_refill: config.permits - div(config.permits, 2),
              init_args: Map.put(state, :consumer, consumer)
            ]

            {:ok, root} = Pulsar.Consumer.start(topic, subscription, Pulsar.Bench.Drain, opts ++ config.ack_opts)

            root
          end

        # The broker subscription is active when the worker enters the callback's init/2.
        Enum.each(1..consumers, fn consumer ->
          receive do
            {:subscribed, ^drain, ^consumer} -> :ok
          after
            60_000 -> raise "consumer #{consumer} did not subscribe to #{topic} within 60 seconds"
          end
        end)

        tracing = if profile?, do: Profile.start()
        {roots, tracing, System.monotonic_time()}
      after
        send(gate, :release)
      end

    drained = await_drained(handled)
    profile = if profile?, do: Profile.stop(tracing)
    acked = if config.ack?, do: await_acked(config, topic, subscription)
    Enum.each(roots, &Pulsar.Consumer.stop/1)

    count = :atomics.get(handled, 1)

    if count != config.backlog do
      raise "#{subscription} received #{count} messages for a backlog of #{config.backlog}: " <>
              "some were delivered again after a reconnection"
    end

    elapsed = System.convert_time_unit(drained - started, :native, :nanosecond)
    rate = config.backlog * 1_000_000_000 / elapsed
    wait = acked && System.convert_time_unit(acked - drained, :native, :microsecond) / 1000
    %{metrics: {rate, wait}, profile: profile}
  end

  defp await_drained(handled, previous \\ 0) do
    receive do
      {:drained, at} -> at
    after
      10_000 ->
        count = :atomics.get(handled, 1)
        if count == previous, do: raise("stalled after #{count} messages"), else: await_drained(handled, count)
    end
  end

  defp await_acked(config, topic, subscription, deadline \\ System.monotonic_time(:millisecond) + 60_000) do
    stats = JSON.decode!(admin(config, :get, topic, "/stats?getPreciseBacklog=true"))
    %{"msgBacklog" => left} = stats["subscriptions"][subscription]

    cond do
      left == 0 ->
        System.monotonic_time()

      System.monotonic_time(:millisecond) > deadline ->
        raise "#{subscription} still had #{left} to acknowledge"

      true ->
        Process.sleep(10)
        await_acked(config, topic, subscription, deadline)
    end
  end

  defp admin(config, method, "persistent://" <> name, path, body \\ nil) do
    request(method, "#{config.admin}/admin/v2/persistent/#{name}#{path}", body)
  end

  # The broker that does not own a topic redirects its admin requests to the one that does.
  defp request(method, url, body) do
    request = if body, do: {url, [], ~c"application/json", body}, else: {url, []}

    case :httpc.request(method, request, [timeout: 10_000, autoredirect: false], body_format: :binary) do
      {:ok, {{_version, 307, _reason}, headers, _body}} ->
        {_key, location} = List.keyfind(headers, ~c"location", 0)
        request(method, List.to_string(location), body)

      {:ok, {{_version, status, _reason}, _headers, body}} when status in 200..299 ->
        body

      other ->
        raise "#{method} #{url} failed: #{inspect(other)}"
    end
  end

  defp summary([nil | _]), do: "-"

  defp summary(values) do
    sorted = Enum.sort(values)
    middle = div(length(sorted), 2)

    median =
      if rem(length(sorted), 2) == 1,
        do: Enum.at(sorted, middle),
        else: (Enum.at(sorted, middle - 1) + Enum.at(sorted, middle)) / 2

    "#{round(median)} (#{round(hd(sorted))}-#{round(List.last(sorted))})"
  end

  defp positive(name, default) do
    case System.fetch_env(name) do
      :error ->
        default

      {:ok, value} ->
        case Integer.parse(value) do
          {integer, ""} when integer > 0 -> integer
          _invalid -> raise ArgumentError, "#{name} must be a positive integer"
        end
    end
  end

  defp boolean(name, default) do
    case System.get_env(name) do
      nil -> default
      "true" -> true
      "false" -> false
      _invalid -> raise ArgumentError, "#{name} must be true or false"
    end
  end
end

Pulsar.Bench.ConsumerDrain.run()
