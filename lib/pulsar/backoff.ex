defmodule Pulsar.Backoff do
  @moduledoc false

  @max_backoff 30_000

  # The wait from which a retried failure is no longer a passing one.
  @sustained 2_000

  @spec next(non_neg_integer()) :: pos_integer()
  def next(0), do: :rand.uniform(100)

  def next(previous) do
    min(round(previous * 2), @max_backoff) + :rand.uniform(100)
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
