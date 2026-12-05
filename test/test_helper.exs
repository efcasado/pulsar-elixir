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

delete_external_namespace = fn namespace, logs ->
  case Fixture.delete_namespace(namespace) do
    :ok ->
      :ok

    {:error, message} ->
      File.mkdir_p!(Path.dirname(logs))
      saved = if Fixture.save_cluster_logs(logs) == :ok, do: "; cluster logs saved to #{logs}", else: ""
      IO.warn("could not delete test namespace #{namespace}#{saved}: #{message}", [])
      :ok
  end
end

if !integration_excluded? do
  namespace = "public/it-#{run_id}"

  cleanup =
    case System.get_env("PULSAR_TEST_CLUSTER", "managed") do
      "managed" ->
        :ok = Fixture.start_pulsar()
        &Fixture.stop_pulsar/0

      # A namespace left behind does not fail a run whose tests passed: the cluster is the
      # developer's own. The cluster's logs are kept, for a report upstream.
      "external" ->
        fn -> delete_external_namespace.(namespace, "test/reports/cluster-#{run_id}.log") end

      mode ->
        Mix.raise("PULSAR_TEST_CLUSTER must be managed or external, got: #{inspect(mode)}")
    end

  :ok = Fixture.create_namespace(namespace)
  ExUnit.configure(pulsar_namespace: namespace)
  ExUnit.after_suite(fn _result -> :ok = cleanup.() end)
end
