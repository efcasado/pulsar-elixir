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
  namespace = "public/it-#{run_id}"

  cleanup =
    case System.get_env("PULSAR_TEST_CLUSTER", "managed") do
      "managed" ->
        :ok = Fixture.start_pulsar()
        &Fixture.stop_pulsar/0

      "external" ->
        fn -> Fixture.delete_namespace(namespace) end

      mode ->
        Mix.raise("PULSAR_TEST_CLUSTER must be managed or external, got: #{inspect(mode)}")
    end

  :ok = Fixture.create_namespace(namespace)
  ExUnit.configure(pulsar_namespace: namespace)
  ExUnit.after_suite(fn _result -> :ok = cleanup.() end)
end
