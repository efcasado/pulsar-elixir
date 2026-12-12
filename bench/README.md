# Benchmarks

Run each one with `mix run bench/<file>`.

| File | Measures | Needs |
|---|---|---|
| `decode_stream.exs` | How fast the connection reassembles and decodes a frame split across packets | Nothing |
| `consumer_drain.exs` | How fast consumers drain a backlog, until the last message is handled and until the broker has every acknowledgement | A broker, such as the test cluster |

## Comparing a change with its base

Results depend on the machine, the resources given to Docker, and whatever else is running. Compare
a change with its base on the same machine, one run after the other, not with the reference
results below.

1. For `consumer_drain.exs`, start the test cluster from your branch with
   `docker compose up -d --wait --wait-timeout 120`, and use it for both revisions.
2. Copy your branch's benchmark into a checkout of the base revision. Run it there, then on your
   branch, with the same toolchain and environment variables.
3. Medians of one revision vary between invocations. In the reference setup below, unbatched
   medians varied by up to 3% and batched ones by more. Before you report a difference within that
   range, run both revisions again, alternating between them, and check that it holds.

Include both results under `### Verification` in the PR.

The test cluster's brokers split a namespace bundle when its traffic passes their thresholds, which
these drains can reach. Splitting unloads the topic, and its consumers reconnect and receive their
unacknowledged messages again. `consumer_drain.exs` then stops because it received more messages
than the backlog holds. Run it again.

## Reference results

`consumer_drain.exs` with its defaults and `PULSAR_BENCH_PROFILE=true`, on 4.0.0, in msg/s. Each
figure is the median of 5 runs, with the slowest and fastest in parentheses. The busy line under
each row comes from one more drain, traced: the share of it each Pulsar process spent running, for
those that ran for at least 1% of it.

```
pulsar 4.0.0: draining 100000 messages, acknowledging each, 5 run(s) per scenario, 1000 permits per consumer
scenario                                               handled                     acked
unbatched, 128 B, 1 consumer(s)            45279 (44379-45593)       44914 (44378-45279)
  busy: Pulsar.Broker 85%, Pulsar.Consumer.Worker 6%
unbatched, 128 B, 4 consumer(s)            43299 (42202-44783)       42248 (40882-43765)
  busy: Pulsar.Broker 84%, Pulsar.Consumer.Worker 1% 1% 1% 1%
unbatched, 1024 B, 1 consumer(s)           41491 (40608-41604)       41208 (40608-41490)
  busy: Pulsar.Broker 85%, Pulsar.Consumer.Worker 7%
unbatched, 1024 B, 4 consumer(s)           39601 (38810-41854)       39159 (38177-41214)
  busy: Pulsar.Broker 84%, Pulsar.Consumer.Worker 1% 1% 1% 1%
batched, 128 B, 1 consumer(s)           562692 (534053-578290)    562639 (534026-578236)
  busy: Pulsar.Consumer.Worker 67%, Pulsar.Broker 24%
batched, 128 B, 4 consumer(s)         1064632 (924761-1068234)  1064488 (924631-1067866)
  busy: Pulsar.Broker 48%, Pulsar.Consumer.Worker 36% 36% 35% 34%
batched, 1024 B, 1 consumer(s)          159032 (144283-185714)    159029 (144280-185699)
  busy: Pulsar.Consumer.Worker 20%, Pulsar.Broker 13%
batched, 1024 B, 4 consumer(s)          194572 (190543-197789)    194570 (190541-197787)
  busy: Pulsar.Broker 14%, Pulsar.Consumer.Worker 6% 5% 5% 5%
```

- Machine: MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores,
  32 GB of memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory
- Cluster: the repository's `docker-compose.yml`, with Pulsar 5.0.1, two brokers, one bookie, and
  Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29
- Run on 2026-12-12
