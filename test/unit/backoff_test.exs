defmodule Pulsar.BackoffTest do
  use ExUnit.Case, async: true

  alias Pulsar.Backoff

  @max 30_000

  test "starts within the first 100ms rather than at zero" do
    for _attempt <- 1..100 do
      wait = Backoff.next(0)
      assert wait >= 1 and wait <= 100
    end
  end

  test "roughly doubles each time" do
    waits = Enum.scan(1..6, 0, fn _attempt, previous -> Backoff.next(previous) end)

    waits
    |> Enum.zip(tl(waits))
    |> Enum.each(fn {previous, next} -> assert next > previous end)
  end

  test "settles at the ceiling, jitter aside" do
    # Jitter is added after the cap, so the ceiling is the bound plus one jitter.
    assert Backoff.next(@max * 10) <= @max + 100
    assert Backoff.next(@max * 10) > @max
  end

  test "never returns the same wait for every caller" do
    # Two connections dropping together must not reconnect in lockstep.
    waits = for _caller <- 1..50, do: Backoff.next(1_000)

    assert Enum.uniq(waits) != [hd(waits)]
  end

  describe "retryable?/1" do
    # What a broker answers, wrapped as Pulsar.Topology.Resolver reports it or not: an outage and a
    # misconfiguration alike, since restarting into either only loads the broker.
    test "accepts whatever the broker refused" do
      refusals = [
        :connection_lost,
        :disconnected,
        :no_broker_available,
        {:ServiceNotReady, nil},
        {:lookup_failed, :TopicNotFound},
        {:TopicNotFound, "missing"},
        {:AuthorizationError, "denied"},
        {:IncompatibleSchema, "refused"},
        {:ConsumerBusy, "Exclusive consumer is already connected"},
        {:partition_metadata_check_failed, :ServiceNotReady}
      ]

      for reason <- refusals, do: assert(Backoff.retryable?(reason), inspect(reason))
    end

    test "rejects a failure of this library's own code" do
      call = {:gen_statem, :call, [self(), :metadata, 5_000]}

      refute Backoff.retryable?({:resolver_failed, :error, %RuntimeError{message: "bug"}})
      refute Backoff.retryable?({:resolver_failed, :exit, :noproc})
      refute Backoff.retryable?({:invalid_partition_count, :invalid})
      # A command that could not be encoded, which the broker connection rescues and returns.
      refute Backoff.retryable?(%Protox.EncodingError{message: "bad field"})

      # A broker that disappears while the resolver calls it is not a fault of the resolver.
      assert Backoff.retryable?({:resolver_failed, :exit, {:noproc, call}})
      assert Backoff.retryable?({:resolver_failed, :exit, {:timeout, call}})
    end
  end

  test "warns about a retry from a two-second wait on" do
    assert Backoff.log_level(1_999) == :debug
    assert Backoff.log_level(2_000) == :warning
  end
end
