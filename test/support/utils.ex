defmodule Pulsar.Test.Support.Utils do
  @moduledoc false
  import ExUnit.Assertions, only: [assert_receive: 2, flunk: 1]
  import ExUnit.Callbacks, only: [on_exit: 1, start_supervised!: 1]

  alias Pulsar.Topology.Controller

  @doc """
  Starts a client of its own for a resource that is expected to be refused.

  A refused resource keeps asking the broker until it is stopped, so one on a client of its own
  is stopped with the test, and its lookups are told apart from the other tests' by client.
  """
  def start_isolated_client(name, broker) do
    start_supervised!(Supervisor.child_spec({Pulsar.Client, name: name, host: broker.service_url}, id: name))

    name
  end

  @doc """
  Reports to the calling test, as `{:lookup, pid}`, each topic lookup whose telemetry metadata
  matches `filter`, such as `client: name` or `topic: topic`, with the process that made it.

  Every attempt to subscribe, register or watch a topic starts with a lookup, so a resource the
  broker refuses is seen asking again without waiting out a time.
  """
  def report_lookups(filter) do
    handler = {__MODULE__, make_ref()}
    event = [:pulsar, :topology, :resolver, :lookup_topic, :stop]
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward_lookup/4, {self(), filter})
    on_exit(fn -> :telemetry.detach(handler) end)
  end

  @doc false
  def forward_lookup(_event, _measurements, metadata, {test, filter}) do
    if Enum.all?(filter, fn {key, value} -> Map.get(metadata, key) == value end), do: send(test, {:lookup, self()})
  end

  @doc """
  Waits until one process of the consumer or producer `root` has made three of the lookups
  `report_lookups/1` reports, and returns it: a resource the broker refuses keeps asking from the
  same process rather than being restarted. The controller's are passed over, as it looks a scalable
  topic up too, and again for as long as it cannot reach the broker.
  """
  def await_lookups(root), do: await_lookups(controller(root), %{})

  defp await_lookups(controller, counts) do
    assert_receive {:lookup, asker} when asker != controller, 15_000
    counts = Map.update(counts, asker, 1, &(&1 + 1))
    if counts[asker] == 3, do: asker, else: await_lookups(controller, counts)
  end

  @doc """
  Returns the controller of a consumer's or producer's root: the process that follows its
  topic's partitions or, for a scalable topic, its layout.
  """
  def controller(root) do
    [controller] =
      for {{Controller, _kind, _topic}, pid, _type, _modules} <- Supervisor.which_children(root), do: pid

    controller
  end

  @doc """
  Returns a consumer's dead letter producer, found among its root's children, or `nil`.
  """
  def dead_letter_producer(root) do
    Enum.find_value(Supervisor.which_children(root), fn
      {{:dead_letter, _topic}, pid, _type, _modules} when is_pid(pid) -> pid
      _child -> nil
    end)
  end

  @doc """
  Runs `send`, a send with a finite timeout, in a task, and returns the task once the send has been
  refused and is waiting to try again.
  """
  def start_waiting(send) do
    %{pid: pid} = task = Task.async(fn -> receive do: (:start -> send.()) end)
    :erlang.trace_pattern({Process, :sleep, 1}, true, [])
    :erlang.trace(pid, true, [:call])
    send(pid, :start)
    assert_receive {:trace, ^pid, :call, {Process, :sleep, _wait}}, 5_000
    :erlang.trace(pid, false, [:call])
    task
  end

  @default_timeout 10_000
  @default_interval_ms 100

  @doc """
  Publishes `messages` to `topic`, and returns their message ids once the broker has stored
  every one.

  A message is a payload, or a `{partition_key, payload}` pair for a topic whose tests care
  which partition, segment or key a message lands under. A scalable topic (`topic://`) is seeded
  the same way, as long as `:producer_opts` leaves batching off, as it is by default: its
  producer does not batch yet. Ids come back in the order the messages
  were handed over, which is the order the producer publishes them in.

  The sends are in flight together rather than one at a time, so seeding a topic costs about a
  sixth of what it did serially. Seeding more than the producer's `:max_pending_messages` in
  one call would be refused rather than queued.

  Messages published together share a publish time, which is stamped to the millisecond. A test
  that seeks by timestamp needs them stamped apart, and publishes its own rather than using
  this.

  The producer is stopped once the messages are in, or once seeding fails: it has no work left,
  and a test that goes on to terminate the topic would otherwise leave it being restarted into a
  topic that is gone.

  ## Options
    - `:client` - the client to publish through (required)
    - `:producer` - the producer's name, by default one derived from the topic
    - `:producer_opts` - anything else the producer should be started with
  """
  def seed_topic(topic, messages, opts) do
    client = Keyword.fetch!(opts, :client)
    name = Keyword.get_lazy(opts, :producer, fn -> "#{topic}-seed" end)
    # A scalable topic is published to by a scalable producer only.
    type = if Pulsar.Topic.scalable?(topic), do: [producer_type: :scalable], else: []
    producer_opts = Keyword.merge(type, Keyword.get(opts, :producer_opts, []))

    {:ok, producer} = Pulsar.Producer.start(topic, [client: client, name: name] ++ producer_opts)

    try do
      :ok = Pulsar.Producer.await_ready(producer)

      messages
      |> Enum.map(fn message ->
        {payload, send_opts} = publish(message)
        {:ok, ref} = Pulsar.Producer.send_async(producer, payload, send_opts)
        ref
      end)
      |> Enum.map(fn ref ->
        {:ok, message_id} = Pulsar.Producer.await(ref)
        message_id
      end)
    after
      # Also when seeding fails, so that the producer does not go on in the shared client. By name,
      # which a root that restarted meanwhile is registered under too.
      Pulsar.Producer.stop(name, client: client)
    end
  end

  @doc """
  Seeds `topic` with `count` entries of `size` batched messages each, and returns their payloads.

  Takes the options of `seed_topic/3`, other than `:producer_opts`.
  """
  def seed_batches(topic, count, size, opts) do
    payloads = for n <- 1..(count * size), do: "Message #{n}"
    # Sent faster than they are flushed, so that every entry carries a full batch.
    producer_opts = [batch_enabled: true, batch_size: size, flush_interval: 30_000]
    message_ids = seed_topic(topic, payloads, Keyword.put(opts, :producer_opts, producer_opts))

    entries = message_ids |> Enum.frequencies_by(&{&1.ledgerId, &1.entryId}) |> Map.values()
    if entries != List.duplicate(size, count), do: flunk("expected #{count} entries of #{size}, got #{inspect(entries)}")

    payloads
  end

  defp publish({key, payload}), do: {payload, [partition_key: key]}
  defp publish(payload), do: {payload, []}

  @doc """
  Polls `fun` until its result satisfies `:until`, and returns that result.

  Fails the test when `:timeout` expires. The budget is a monotonic deadline, so time spent
  inside `fun` counts against it too. `:until` defaults to a truthiness check.
  """
  def wait_for(fun, opts \\ []) do
    until = Keyword.get(opts, :until, &Function.identity/1)
    interval = Keyword.get(opts, :interval, @default_interval_ms)
    description = Keyword.get(opts, :description, "condition")
    deadline = System.monotonic_time(:millisecond) + Keyword.get(opts, :timeout, @default_timeout)

    poll(fun, until, deadline, interval, description)
  end

  defp poll(fun, until, deadline, interval, description) do
    observation = fun.()

    if until.(observation) do
      observation
    else
      retry(fun, until, deadline, interval, description, observation)
    end
  end

  defp retry(fun, until, deadline, interval, description, observation) do
    case deadline - System.monotonic_time(:millisecond) do
      remaining when remaining > 0 ->
        Process.sleep(min(interval, remaining))
        poll(fun, until, deadline, interval, description)

      _expired ->
        flunk("Timed out waiting for #{description}; last observation: #{inspect(observation)}")
    end
  end
end
