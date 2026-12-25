defmodule Pulsar.Backoff do
  @moduledoc false

  # Ceiling for a single wait in an unbounded retry, the kind `next/1` drives.
  @max_backoff 30_000

  # The wait from which a retried failure is no longer a passing one.
  @sustained 2_000

  @spec next(non_neg_integer()) :: pos_integer()
  def next(0), do: :rand.uniform(100)

  def next(previous) do
    min(round(previous * 2), @max_backoff) + :rand.uniform(100)
  end

  @doc """
  Runs `fun`, retrying the failures `retryable?` accepts and backing off between attempts.

  `fun` returns `{:error, reason}` to fail and anything else to succeed. `budget` is how long
  retrying may take in total, in milliseconds, or `:infinity`; the error is returned unchanged
  once `retryable?` rejects its reason or the budget is exhausted.

  Blocks the calling process, so this is for a process with nothing else to do meanwhile.
  """
  @spec run((-> result), (term() -> boolean()), timeout()) :: result when result: term()
  def run(fun, retryable?, :infinity) when is_function(fun, 0) and is_function(retryable?, 1) do
    run(fun, retryable?, :infinity, 0)
  end

  def run(fun, retryable?, budget)
      when is_function(fun, 0) and is_function(retryable?, 1) and is_integer(budget) and budget >= 0 do
    run(fun, retryable?, System.monotonic_time(:millisecond) + budget, 0)
  end

  # Against a deadline rather than by subtracting the sleeps, so that the time `fun` itself
  # spends counts too.
  defp run(fun, retryable?, deadline, backoff) do
    case fun.() do
      {:error, reason} = error ->
        if retryable?.(reason) do
          retry(error, fun, retryable?, deadline, backoff)
        else
          error
        end

      result ->
        result
    end
  end

  defp retry(error, fun, retryable?, deadline, backoff) do
    wait = next(backoff)

    case retry_wait(deadline, wait) do
      :exhausted ->
        error

      retry_wait ->
        Process.sleep(retry_wait)
        run(fun, retryable?, deadline, wait)
    end
  end

  defp retry_wait(:infinity, wait), do: wait

  defp retry_wait(deadline, wait) do
    case deadline - System.monotonic_time(:millisecond) do
      remaining when remaining > 0 -> min(wait, remaining)
      _elapsed -> :exhausted
    end
  end

  @doc """
  The level to log a retry that waits `wait` at: a warning once the failure has outlasted a broker
  restarting or handing a topic over, so that a passing one stays quiet.
  """
  @spec log_level(pos_integer()) :: :debug | :warning
  def log_level(wait) when wait < @sustained, do: :debug
  def log_level(_wait), do: :warning

  @doc """
  Whether a call that exited with `reason` found its server not running, or shut down before it
  answered.
  """
  defguard is_stopped(reason)
           when reason in [:noproc, :normal, :shutdown] or
                  (is_tuple(reason) and tuple_size(reason) == 2 and elem(reason, 0) == :shutdown)

  @doc """
  Whether to try `reason` again. A broker's refusal is retried for as long as it lasts, whatever
  its reason: a misconfiguration is fixed outside the application, and restarting into it again
  only loads the broker. Only a failure of this library's own code is not.
  """
  @spec retryable?(term()) :: boolean()
  def retryable?({:resolver_failed, :exit, reason}), do: retryable_resolver_exit?(reason)
  def retryable?({:resolver_failed, _kind, _reason}), do: false
  def retryable?({:invalid_partition_count, _count}), do: false
  # Raised here, before the broker saw anything, as encoding a malformed command is.
  def retryable?(%{__exception__: true}), do: false
  def retryable?(_reason), do: true

  # A broker can disappear after the resolver selects its pid but before the call reaches it.
  # Keep the call context in the match so an arbitrary resolver exit with the same atom remains
  # a programming failure rather than an infinite retry.
  defp retryable_resolver_exit?({reason, {server, :call, _args}})
       when (is_stopped(reason) or reason == :timeout) and server in [:gen_statem, GenServer], do: true

  defp retryable_resolver_exit?(_reason), do: false
end
