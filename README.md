# Elixir Client for Apache Pulsar

[![CI](https://github.com/efcasado/pulsar-elixir/actions/workflows/ci.yml/badge.svg)](https://github.com/efcasado/pulsar-elixir/actions/workflows/ci.yml)
[![Coverage Status](https://coveralls.io/repos/github/efcasado/pulsar-elixir/badge.svg?branch=main)](https://coveralls.io/github/efcasado/pulsar-elixir?branch=main)
[![Package Version](https://img.shields.io/hexpm/v/pulsar_elixir.svg)](https://hex.pm/packages/pulsar_elixir)
[![hexdocs.pm](https://img.shields.io/badge/hex-docs-purple.svg)](https://hexdocs.pm/pulsar_elixir/)

An Elixir client for [Apache Pulsar](https://pulsar.apache.org/).


## Features

- ⭐ Works with [Broadway](https://github.com/dashbitco/broadway) (see [off_broadway_pulsar](https://github.com/efcasado/off_broadway_pulsar))
- 🔌 Broker connection pools
- 🔐 SSL encryption
- 🔑 Authentication
- 📥 Consumers (including stream-friendly Reader interface; see [guide](https://hexdocs.pm/pulsar_elixir/reader.html))
- 📤 Producers
- 🪾 Partitioned topics
- 📈 Scalable topics (see [guide](https://hexdocs.pm/pulsar_elixir/scalable_topics.html))
- 🏎️ Compacted topics
- ✅ ACK, NACK, and redelivery (see [guide](https://hexdocs.pm/pulsar_elixir/acknowledgements.html))
- 📝 Schemas (see [guide](https://hexdocs.pm/pulsar_elixir/schemas.html))
- 🔪 Chunking (see [guide](https://hexdocs.pm/pulsar_elixir/chunking.html))
- 🍱 Batching (see [guide](https://hexdocs.pm/pulsar_elixir/batching.html))
- 🗜️ Compression
- ☠️ Dead-letter topics (see [guide](https://hexdocs.pm/pulsar_elixir/dead_letter_policies.html))


## Installation

Add `:pulsar_elixir` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:pulsar, "~> 4.0.0", hex: :pulsar_elixir} <!-- x-release-please-version -->
  ]
end
```

**Upgrading from 4.0.0?** Classic and queue consumers now group individual ACKs by default.
They flush at 100 distinct entries or when the worker handles a 100 ms timer. A crash can
cause more redeliveries. Set `ack_group_size: 1` for immediate ACKs. This sends one frame per
entry even when a manual call supplies a list. Pass the original
message IDs to `ack/2` and `nack/2`. Malformed IDs, including plain maps, now return
`{:error, :invalid_message_id}` for the whole call. See the
[acknowledgement guide](docs/acknowledgements.md#grouping-individual-acknowledgements).

Upgrading from 3.x? See the
[upgrade guide](docs/upgrading_to_4.0.md). 4.0 removes `consumer_count`; additional consumers
on a subscription are separately named resources.


## Quick Start

Assuming you have Pulsar running on `localhost:6650`, the quickest way to consume messages
from a Pulsar topic is using the Reader interface, reading through a client:

```elixir
{:ok, _pid} = Pulsar.Client.start_link(host: "pulsar://localhost:6650")

"persistent://my-tenant/my-namespace/my-topic"
|> Pulsar.Reader.stream(timeout: 100)
|> Enum.map(fn msg -> String.to_integer(msg.payload) end)
|> Enum.filter(fn n -> rem(n, 2) == 0 end)
|> Enum.map(fn n -> n * 2 end)
```

For more complex scenarios and assuming that you have implemented a basic consumer like the
one below:

```elixir
defmodule MyPulsarConsumer do
  use Pulsar.Consumer.Callback

  def handle_message(message, state) do
    IO.puts("Received: #{message.payload}")
    {:ok, state}
  end
end
```

Put a client in your supervision tree and declare its consumers and producers on it:

```elixir
children = [
  {Pulsar.Client,
   host: "pulsar://localhost:6650",
   producers: [
     [topic: "persistent://my-tenant/my-namespace/my-topic", name: :my_producer]
   ],
   consumers: [
     [topic: "persistent://my-tenant/my-namespace/my-topic",
      subscription_name: "my-subscription",
      callback_module: MyPulsarConsumer]
   ]}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

The client is the only thing your tree holds; consumers and producers run under it. Sets
only known at runtime are added with `Pulsar.Consumer.start/1` and `Pulsar.Producer.start/1`.
Resource initialization is asynchronous, so operations may temporarily return
`{:error, :not_ready}`. Call `Pulsar.Consumer.await_ready/2` or
`Pulsar.Producer.await_ready/2` when work must wait for topic discovery and worker
initialization:

```elixir
:ok = Pulsar.Producer.await_ready(:my_producer, timeout: 10_000)
```

Sending a message using the configured producer can be done as follows:

```elixir
Pulsar.Producer.send(:my_producer, "Hello, Pulsar!")
```

In a script or an IEx session, start the client directly and add to it as you go:

```elixir
{:ok, _pid} = Pulsar.Client.start_link(host: "pulsar://localhost:6650")
{:ok, _pid} = Pulsar.Producer.start(topic: "persistent://public/default/t", name: :p)
```

Brokers, consumers and producers belong to the `:default` client unless told otherwise.
Several clients can coexist, which is useful when connecting to more than one cluster:

```elixir
children = [
  {Pulsar.Client, name: :client_1, host: "pulsar://host.cluster1.com:6650"},
  {Pulsar.Client, name: :client_2, host: "pulsar://host.cluster2.com:6650"}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

When one broker connection becomes a throughput bottleneck, configure a larger pool on the
client. Logical consumer and producer workers are assigned across the connections round-robin.
Each extra slot opens another process and TCP connection to every discovered broker, so increase
it only for workloads with enough concurrent workers to benefit, and benchmark the result:

```elixir
{Pulsar.Client,
 host: "pulsar://localhost:6650",
 connections_per_broker: 4}
```

A consumer or producer added at runtime selects its client with `:client`:

```elixir
Pulsar.Producer.start(
  client: :client_1,
  topic: "persistent://my-tenant/my-namespace/my-topic",
  name: :my_producer_1
)
```

See the [architecture guide](https://hexdocs.pm/pulsar_elixir/architecture.html) for ownership,
resource lifecycle, and recovery details.

If your Pulsar cluster requires authentication, you can configure it in the client
using the `auth` key:

```elixir
auth: [
  type: Pulsar.Auth.OAuth2,
  opts: [
    client_id: "<YOUR-OAUTH2-CLIENT-ID>",
    client_secret: "<YOUR-OAUTH2-CLIENT-SECRET>",
    site: "<YOUR-OAUTH2-ISSUER-URL>",
    audience: "<YOUR-OAUTH2-AUDIENCE>"
  ]
]
```


## Testing

To run the tests, run the following command:

```
mix test
```

Each integration run uses a fresh Pulsar namespace. Each invocation writes a separate JUnit
report under `test/reports/`.
By default, the test harness starts and stops the Docker Compose cluster, which publishes loopback
ports `6650`, `6651`, `8080`, and `8081`.

To run multiple suites in parallel, start the cluster once and use external mode in every test
invocation that shares it:

```sh
docker compose up -d --wait --wait-timeout 120
PULSAR_TEST_CLUSTER=external mix test test/integration/consumer --max-cases 2
```

Run `docker compose down` after all shared runs have finished.

If you want to run only a subset of tests, specify the file including the tests you want to run

```
mix test test/integration/consumer/flow_control_test.exs
```

You can also run individual tests by passing the line number where they are defined

```
mix test test/integration/consumer/flow_control_test.exs:26
```

The `examples` directory includes a number of examples that demonstrate the use of the Pulsar client.
For example:

```
mix run examples/bingo.exs
```


## Contributing

See the [contributor guide](https://github.com/efcasado/pulsar-elixir/blob/main/CONTRIBUTING.md)
for pull request guidelines, commit conventions, and how to verify compatibility with
`off_broadway_pulsar`.
