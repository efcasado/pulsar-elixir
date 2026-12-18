# consumer_drain.exs results

These results measure [b300975](https://github.com/efcasado/pulsar-elixir/commit/b300975),
before the consumer buffered ACKs for producer batches.
[bench/README.md](../README.md#recording-results) says when to update this file.

## Input

| Setting | Value |
|---|---|
| Backlog | 1,000,000 messages per topic, filled before the drain is timed |
| Runs | 5 per row, then 1 traced run for the busy column |
| Subscription | Shared, from the earliest message, new for every run |
| Acknowledgement | Automatic. The worker flushes at 100 distinct entries or when it handles a 100 ms timer. It acknowledges a producer batch as soon as its last message is handled |
| Flow window | 1,000 permits per consumer. When 500 or fewer are left, the consumer grants 500 more, plus any that a batch drew below zero |
| Batching | Producer defaults: up to 100 messages or 131,072 bytes of uncompressed payload per entry, flushed every 10 ms. Here every entry holds up to 100 messages |

The longer backlog reduces the share of the drain spent waiting for the last ACK flush.

```sh
export PULSAR_BENCH_MESSAGES=1000000 PULSAR_BENCH_PROFILE=true
PULSAR_BENCH_CONNECTIONS=1 mix run bench/consumer_drain.exs
PULSAR_BENCH_CONNECTIONS=4 mix run bench/consumer_drain.exs
```

On the current branch, compare immediate ACKs with `PULSAR_BENCH_ACK_BUFFER_SIZE=1`
or a shorter timer with `PULSAR_BENCH_ACK_FLUSH_INTERVAL_MS=10`. Leave both unset
for the client defaults and for older revisions. [PR #361](https://github.com/efcasado/pulsar-elixir/pull/361)
compares the revisions on the same backlog.

## Setup

- MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores, 32 GB of
  memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory. The cluster and the
  benchmark share the machine's cores.
- The repository's `docker-compose.yml`: Pulsar 5.0.1, two brokers, one bookie, and Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29

## Variation

Across two invocations of each command, the largest changes in the handled and acked
medians were 3.2% for unbatched traffic and 4.9% for batched traffic, relative to the
first invocation.

## Results

Handled is the rate until the callback has handled the last message. Acked is the rate until the
topic stats show nothing left to acknowledge. Both are the median of the runs, in msg/s, with the
slowest and fastest in parentheses.

Busy is the share of the traced run, from releasing the consumers to the last message handled,
that each Pulsar process spent running, for those at 1% or more. Broker is `Pulsar.Broker`, a
connection, and Worker is `Pulsar.Consumer.Worker`, a consumer's worker, with one figure per
process.

| Batching | Payload | Consumers | Connections per broker | Handled | Acked | Busy |
|---|--:|--:|--:|--:|--:|---|
| No | 128 B | 1 | 1 | 161,362 (159,253–167,122) | 161,361 (159,253–167,121) | Worker 78%, Broker 39% |
| No | 128 B | 1 | 4 | 166,633 (161,773–168,698) | 166,632 (161,772–168,698) | Worker 75%, Broker 39% |
| No | 128 B | 4 | 1 | 237,746 (222,609–242,509) | 232,545 (217,560–237,745) | Broker 60%, Worker 35/34/34/34% |
| No | 128 B | 4 | 4 | 223,844 (209,055–228,551) | 218,517 (204,244–225,286) | Worker 30/30/30/29%, Broker 16/16/15/15% |
| No | 1,024 B | 1 | 1 | 120,468 (116,617–121,729) | 120,468 (116,616–121,729) | Worker 69%, Broker 36% |
| No | 1,024 B | 1 | 4 | 122,523 (120,897–124,816) | 122,522 (120,896–124,815) | Worker 68%, Broker 35% |
| No | 1,024 B | 4 | 1 | 139,891 (137,051–146,765) | 139,891 (137,050–146,764) | Broker 41%, Worker 19/19/19/19% |
| No | 1,024 B | 4 | 4 | 137,742 (137,466–145,371) | 137,741 (135,394–143,262) | Worker 20/20/20/20%, Broker 12/12/11/11% |
| Yes | 128 B | 1 | 1 | 523,834 (466,551–534,822) | 523,828 (466,549–534,820) | Worker 66%, Broker 15% |
| Yes | 128 B | 1 | 4 | 522,167 (483,113–536,224) | 522,162 (483,110–536,222) | Worker 65%, Broker 15% |
| Yes | 128 B | 4 | 1 | 961,228 (822,599–968,193) | 961,214 (822,592–968,174) | Worker 31/31/30/30%, Broker 27% |
| Yes | 128 B | 4 | 4 | 902,409 (797,217–925,259) | 902,395 (797,203–925,248) | Worker 33/32/32/32%, Broker 8/8/8/8% |
| Yes | 1,024 B | 1 | 1 | 172,324 (169,143–185,838) | 172,323 (169,142–185,837) | Worker 25%, Broker 10% |
| Yes | 1,024 B | 1 | 4 | 174,402 (168,449–184,080) | 174,401 (168,449–184,080) | Worker 24%, Broker 9% |
| Yes | 1,024 B | 4 | 1 | 193,862 (183,568–194,468) | 193,861 (183,567–194,467) | Broker 10%, Worker 6/6/6/6% |
| Yes | 1,024 B | 4 | 4 | 198,850 (186,992–201,607) | 198,849 (186,991–201,606) | Worker 7/7/7/7%, Broker 3/3/3/3% |

With four consumers sharing a connection, the callbacks handled 237,746 unbatched 128 B
messages/s. Including the time to acknowledge all of them, the rate was 232,545 messages/s.
