alias Pulsar.Test.Support.System, as: Fixture

run_id = Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

Application.put_env(:junit_formatter, :report_dir, "test/reports")
Application.put_env(:junit_formatter, :report_file, "junit-#{run_id}.xml")
Application.put_env(:junit_formatter, :automatic_create_dir?, true)

Application.ensure_all_started(:telemetry_test)

# Most of what a test waits on here is a broker round trip, which the 100ms default does not
# cover. refute_receive keeps its own, shorter default, so asserting absence stays quick.
ExUnit.configure(
  formatters: [ExUnit.CLIFormatter, JUnitFormatter],
  capture_log: true,
  assert_receive_timeout: 5_000
)

ExUnit.start()

# The CLI tag filters are already applied when this file loads, so we can skip
# the (slow) docker-compose cluster when no integration test is going to run.
excluded_tags = Keyword.get(ExUnit.configuration(), :exclude, [])

integration_excluded? =
  Enum.any?(excluded_tags, fn
    :integration -> true
    {:integration, _value} -> true
    _tag -> false
  end)

if !integration_excluded? do
  case System.get_env("PULSAR_TEST_CLUSTER", "managed") do
    "managed" ->
      :ok = Fixture.start_pulsar()

      # Finish teardown when IEx stays open, with an exit hook for setup or compile errors.
      started = :atomics.new(1, [])

      cleanup_once = fn _ ->
        if :atomics.compare_exchange(started, 1, 0, 1) == :ok do
          :ok = Fixture.stop_pulsar()
        end
      end

      ExUnit.after_suite(cleanup_once)
      System.at_exit(cleanup_once)

    "external" ->
      :ok

    mode ->
      Mix.raise("PULSAR_TEST_CLUSTER must be managed or external, got: #{inspect(mode)}")
  end
end
