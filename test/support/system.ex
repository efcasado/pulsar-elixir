defmodule Pulsar.Test.Support.System do
  @moduledoc false

  require Logger

  @brokers [
    %{
      container: "broker1",
      web_port: 8080,
      service_port: 6650,
      admin_url: "http://127.0.0.1:8080",
      service_url: "pulsar://127.0.0.1:6650",
      health_url: "http://127.0.0.1:8080/admin/v2/brokers/health"
    },
    %{
      container: "broker2",
      web_port: 8081,
      service_port: 6651,
      admin_url: "http://127.0.0.1:8081",
      service_url: "pulsar://127.0.0.1:6651",
      health_url: "http://127.0.0.1:8081/admin/v2/brokers/health"
    }
  ]

  def broker do
    Enum.random(@brokers)
  end

  def brokers do
    @brokers
  end

  def topic(namespace, name, scheme \\ "persistent") do
    "#{scheme}://#{namespace}/#{name}"
  end

  def kill_broker(%{container: container} = _broker) do
    {_out, 0} = System.cmd("docker", ["kill", container], stderr_to_stdout: true)
    :ok
  end

  def start_pulsar do
    Logger.info("Starting Pulsar ...")

    {_output, 0} =
      System.cmd("docker", ["compose", "up", "-d", "--wait", "--wait-timeout", "120"], stderr_to_stdout: true)

    :ok
  end

  def stop_pulsar do
    Logger.info("Stopping Pulsar ...")
    {_output, 0} = System.cmd("docker", ["compose", "down"], stderr_to_stdout: true)
    :ok
  end

  def create_namespace(namespace), do: namespace_admin(["create", namespace])

  @doc """
  Deletes `namespace` and what it holds, trying `attempts` times in all.

  Pulsar 5.0.1 can run two deletes of one scalable topic at once while it deletes a namespace,
  and the one that finds the topic gone fails the namespace delete, though the topic is gone:
  see https://github.com/efcasado/pulsar-elixir/issues/305. Another attempt then finds nothing
  left to race on. Answers the last attempt's error once they are spent.
  """
  @spec delete_namespace(String.t(), pos_integer()) :: :ok | {:error, String.t()}
  def delete_namespace(namespace, attempts \\ 3) do
    case namespace_admin_result(["delete", "--force", namespace]) do
      :ok ->
        :ok

      {:error, _message} when attempts > 1 ->
        Process.sleep(1_000)
        delete_namespace(namespace, attempts - 1)

      error ->
        error
    end
  end

  @doc """
  Writes the logs of the cluster's containers to `path`, for a failure seen after the run.

  By container name, as docker-compose.yml fixes them, so that it finds a cluster started from
  another checkout.
  """
  @spec save_cluster_logs(Path.t()) :: :ok | {:error, File.posix()}
  def save_cluster_logs(path) do
    logs =
      for container <- ~w(oxia bookie broker1 broker2) do
        {output, _code} = System.cmd("docker", ["logs", container], stderr_to_stdout: true)
        ["==> ", container, " <==\n", output, "\n"]
      end

    File.write(path, logs)
  end

  defp namespace_admin(args) do
    case namespace_admin_result(args) do
      :ok -> :ok
      {:error, message} -> raise message
    end
  end

  defp namespace_admin_result(args) do
    broker = broker()
    command = ["bin/pulsar-admin", "--admin-url", broker.admin_url, "namespaces" | args]

    case docker_exec(broker.container, command) do
      {_output, 0} -> :ok
      {output, code} -> {:error, "pulsar-admin namespaces #{Enum.join(args, " ")} failed (exit #{code}): #{output}"}
    end
  end

  def create_topic(topic, partitions \\ 0)

  def create_topic(topic, 0) do
    broker = broker()
    command = ["bin/pulsar-admin", "--admin-url", broker.admin_url, "topics", "create", topic]

    {_, 0} = docker_exec(command)
    :ok
  end

  def create_topic(topic, n) do
    broker = broker()

    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "create-partitioned-topic",
      topic,
      "--partitions",
      "#{n}"
    ]

    {_, 0} = docker_exec(command)
    :ok
  end

  def update_partitions(topic, n) do
    broker = broker()

    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "update-partitioned-topic",
      topic,
      "--partitions",
      "#{n}"
    ]

    {_, 0} = docker_exec(command)
    :ok
  end

  def enable_deduplication(topic) do
    broker = broker()

    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topicPolicies",
      "set-deduplication",
      "--enable",
      topic
    ]

    case docker_exec(command) do
      {_output, 0} -> :ok
      {output, code} -> raise "enabling deduplication on #{topic} failed (exit #{code}): #{output}"
    end
  end

  # Closes the topic to new messages, so a consumer that drains it is told it has reached the end.
  # A partitioned topic needs `partitioned?: true`, since the plain command is refused for it.
  def terminate_topic(topic, opts \\ []) do
    broker = broker()
    subcommand = if Keyword.get(opts, :partitioned?, false), do: "partitioned-terminate", else: "terminate"
    command = ["bin/pulsar-admin", "--admin-url", broker.admin_url, "topics", subcommand, topic]

    case docker_exec(command) do
      {_output, 0} -> :ok
      {output, code} -> raise "terminating #{topic} failed (exit #{code}): #{output}"
    end
  end

  # Creates `subscription` on `topic`, on every partition of a partitioned one, at its start.
  def create_subscription(topic, subscription) do
    broker = broker()

    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "create-subscription",
      "-s",
      subscription,
      "-m",
      "earliest",
      topic
    ]

    case docker_exec(broker.container, command) do
      {_output, 0} -> :ok
      {output, code} -> raise "creating #{subscription} on #{topic} failed (exit #{code}): #{output}"
    end
  end

  def unload_topic(topic) do
    broker = broker()
    command = ["bin/pulsar-admin", "--admin-url", broker.admin_url, "topics", "unload", topic]

    {_, 0} = docker_exec(command)
    :ok
  end

  # Scalable topic helpers take a `topic://tenant/namespace/name`. produce_messages/3 then uses
  # the CLI's V5 client, which only a `topic://` name selects.

  def create_scalable_topic("topic://" <> _ = topic, segments \\ 1) do
    scalable_topics_admin(["create", "--segments", "#{segments}", topic])
    :ok
  end

  def split_scalable_segment("topic://" <> _ = topic, segment_id) do
    scalable_topics_admin(["split-segment", "--segment-id", "#{segment_id}", topic])
    :ok
  end

  def merge_scalable_segments("topic://" <> _ = topic, segment_id_1, segment_id_2) do
    scalable_topics_admin([
      "merge-segments",
      "--segment-id-1",
      "#{segment_id_1}",
      "--segment-id-2",
      "#{segment_id_2}",
      topic
    ])

    :ok
  end

  # Turns a regular topic into a scalable one in place, which the CLI names without a scheme.
  # Unlike the others here, it takes the regular topic. Refused while a client that is not
  # V5-managed is attached to it, unless `force: true`.
  def migrate_topic("persistent://" <> name, opts \\ []) do
    force = if Keyword.get(opts, :force, false), do: ["--force"], else: []
    # The broker's reason for a refusal is on stderr.
    scalable_topics_admin(["migrate" | force] ++ [name], stderr_to_stdout: true)
    :ok
  end

  # Segments are keyed by integer id.
  def scalable_topic_metadata("topic://" <> _ = topic) do
    ["get-metadata", topic]
    |> scalable_topics_admin_json()
    |> Map.update!("segments", fn segments ->
      Map.new(segments, fn {id, segment} -> {String.to_integer(id), segment} end)
    end)
  end

  def scalable_topic_stats("topic://" <> _ = topic) do
    scalable_topics_admin_json(["stats", topic])
  end

  defp scalable_topics_admin(args, opts \\ []) do
    broker = broker()
    command = ["bin/pulsar-admin", "--admin-url", broker.admin_url, "scalable-topics" | args]

    case System.cmd("docker", ["exec", broker.container | command], opts) do
      {output, 0} -> output
      {output, code} -> raise "scalable-topics #{Enum.join(args, " ")} failed (exit #{code}): #{output}"
    end
  end

  # Reads stdout alone, so log lines the CLI writes to stderr stay out of the JSON.
  defp scalable_topics_admin_json(args) do
    output = scalable_topics_admin(args, stderr_to_stdout: false)

    case Jason.decode(output) do
      {:ok, json} -> json
      {:error, _reason} -> raise "scalable-topics #{Enum.join(args, " ")} printed no JSON: #{output}"
    end
  end

  def produce_messages(topic, messages, broker \\ broker()) do
    base_cmd = [
      "bin/pulsar-client",
      "--url",
      broker.service_url,
      "produce",
      topic
    ]

    Enum.each(messages, fn
      {key, message} ->
        {_, 0} = docker_exec(broker.container, base_cmd ++ ["-m", message, "-k", key])

      message when is_binary(message) ->
        {_, 0} = docker_exec(broker.container, base_cmd ++ ["-m", message])
    end)

    :ok
  end

  def topic_subscriptions(topic, broker \\ broker()) do
    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "subscriptions",
      topic
    ]

    case docker_exec(broker.container, command) do
      {raw_subscriptions, 0} ->
        subscriptions = String.split(raw_subscriptions)

        {:ok, subscriptions}

      {error_output, exit_code} ->
        {:error, %{exit_code: exit_code, message: error_output}}
    end
  end

  def list_topics(namespace, broker \\ broker()) do
    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "list",
      namespace
    ]

    case docker_exec(broker.container, command) do
      {raw_topics, 0} ->
        topics =
          raw_topics
          |> String.split("\n", trim: true)
          |> Enum.map(&String.trim/1)
          |> Enum.reject(&(&1 == ""))

        {:ok, topics}

      {error_output, exit_code} ->
        {:error, %{exit_code: exit_code, message: error_output}}
    end
  end

  def compact_topic(topic, broker \\ broker()) do
    compact = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "compact",
      topic
    ]

    case docker_exec(broker.container, compact) do
      {_output, 0} ->
        await_compaction(topic, broker)

      {error_output, exit_code} ->
        {:error, %{exit_code: exit_code, message: error_output}}
    end
  end

  defp await_compaction(topic, broker) do
    command = [
      "bin/pulsar-admin",
      "--admin-url",
      broker.admin_url,
      "topics",
      "compaction-status",
      topic,
      "--wait-complete"
    ]

    case docker_exec(broker.container, command) do
      {_output, 0} ->
        :ok

      {error_output, exit_code} ->
        {:error, %{exit_code: exit_code, message: error_output}}
    end
  end

  defp docker_exec(command) do
    broker = broker()

    docker_exec(broker.container, command)
  end

  defp docker_exec(container, command) do
    System.cmd("docker", ["exec", container | command], stderr_to_stdout: true)
  end
end
