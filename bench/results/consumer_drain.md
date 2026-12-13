# consumer_drain.exs results

The commit that last changed the Results table is the revision measured.
[bench/README.md](../README.md#recording-results) says when to update this file.

## Input

| Setting | Value |
|---|---|
| Backlog | 100,000 messages per topic, filled before the drain is timed |
| Runs | 5 per row, then 1 traced run for the busy column |
| Subscription | Shared, from the earliest message, new for every run |
| Acknowledgement | Automatic. The worker groups unbatched entries at 100 IDs or 100 ms. A producer batch is acknowledged as soon as its last message is handled |
| Flow window | 1,000 permits per consumer. When 500 or fewer are left, the consumer grants 500 more, plus any that a batch drew below zero |
| Batching | Producer defaults: up to 100 messages or 131,072 bytes of uncompressed payload per entry, flushed every 10 ms. Here every entry holds up to 100 messages |

```sh
PULSAR_BENCH_PROFILE=true mix run bench/consumer_drain.exs
PULSAR_BENCH_PROFILE=true PULSAR_BENCH_CONNECTIONS=4 mix run bench/consumer_drain.exs
```

## Setup

- MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores, 32 GB of
  memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory. The cluster and the
  benchmark share the machine's cores.
- The repository's `docker-compose.yml`: Pulsar 5.0.1, two brokers, one bookie, and Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29

## Variation

Across two invocations of each command, the handled and acked medians changed by up to
41% for unbatched traffic and 18% for batched traffic, relative to the first invocation.
With several consumers a partial group can leave the broker waiting for the last worker's
timer after the callbacks finish.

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
| No | 128 B | 1 | 1 | 208,581 (199,318–214,743) | 208,579 (199,312–214,722) | Worker 79%, Broker 44% |
| No | 128 B | 1 | 4 | 192,863 (181,681–206,265) | 192,859 (181,676–206,261) | Worker 83%, Broker 46% |
| No | 128 B | 4 | 1 | 285,366 (266,674–308,659) | 266,661 (219,598–291,139) | Broker 79%, Worker 42/41/41/39% |
| No | 128 B | 4 | 4 | 301,018 (267,981–382,280) | 263,087 (208,935–382,273) | Worker 59/59/58/56%, Broker 33/33/32/32% |
| No | 1,024 B | 1 | 1 | 125,961 (118,908–128,441) | 125,958 (118,906–128,438) | Worker 69%, Broker 39% |
| No | 1,024 B | 1 | 4 | 126,323 (120,151–130,941) | 126,322 (120,149–130,939) | Worker 66%, Broker 37% |
| No | 1,024 B | 4 | 1 | 124,853 (122,013–142,674) | 124,851 (122,012–142,671) | Broker 44%, Worker 19/19/19/19% |
| No | 1,024 B | 4 | 4 | 136,201 (113,212–152,620) | 131,179 (101,182–142,851) | Worker 20/20/20/20%, Broker 12/12/12/12% |
| Yes | 128 B | 1 | 1 | 521,390 (498,648–574,572) | 521,346 (498,605–574,494) | Worker 69%, Broker 16% |
| Yes | 128 B | 1 | 4 | 555,814 (521,956–566,052) | 555,712 (521,911–566,011) | Worker 72%, Broker 16% |
| Yes | 128 B | 4 | 1 | 1,014,970 (947,871–1,051,539) | 1,014,924 (947,739–1,051,369) | Worker 34/33/33/31%, Broker 29% |
| Yes | 128 B | 4 | 4 | 1,023,164 (963,879–1,042,513) | 1,023,119 (963,619–1,042,314) | Worker 38/36/35/35%, Broker 9/9/8/8% |
| Yes | 1,024 B | 1 | 1 | 175,882 (147,390–180,981) | 175,873 (147,384–180,970) | Worker 21%, Broker 9% |
| Yes | 1,024 B | 1 | 4 | 171,405 (148,977–181,109) | 171,396 (148,976–181,100) | Worker 23%, Broker 9% |
| Yes | 1,024 B | 4 | 1 | 183,726 (164,824–192,573) | 183,719 (164,814–192,564) | Broker 10%, Worker 7/7/7/6% |
| Yes | 1,024 B | 4 | 4 | 202,455 (195,629–203,846) | 202,440 (195,621–203,838) | Worker 7/7/7/7%, Broker 3/3/3/3% |

With four consumers sharing a connection, the broker had acknowledged 266,661 unbatched
128 B messages/s by the end of the drain. The callbacks handled 285,366 messages/s. Producer
batches of 100 reached about one million messages/s at the same payload size with either
connection count.
