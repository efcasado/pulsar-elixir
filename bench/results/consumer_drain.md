# consumer_drain.exs results

Entries are newest first. [bench/README.md](../README.md#recording-results) says when to add one.

## 4.0.0 on an M1 Pro, 2026-12-12

The library at v4.0.0 (31f1fe5), measured with `bench/consumer_drain.exs` as #351 added it.

### Input

| Setting | Value |
|---|---|
| Backlog | 100,000 messages per topic, filled before the drain is timed |
| Runs | 5 per row, then 1 traced run for the busy column |
| Subscription | Shared, from the earliest message, new for every run |
| Acknowledgement | Each message when the callback returns. A batched entry is acknowledged to the broker once, after all of its messages are handled |
| Flow window | 1,000 permits per consumer. When 500 or fewer are left, the consumer grants 500 more, plus any that a batch drew below zero |
| Batching | Producer defaults: up to 100 messages or 131,072 bytes of uncompressed payload per entry, flushed every 10 ms. Here every entry holds up to 100 messages |

```sh
PULSAR_BENCH_PROFILE=true mix run bench/consumer_drain.exs
PULSAR_BENCH_PROFILE=true PULSAR_BENCH_CONNECTIONS=4 mix run bench/consumer_drain.exs
```

### Setup

- MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores, 32 GB of
  memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory. The cluster and the
  benchmark share the machine's cores.
- The repository's `docker-compose.yml`: Pulsar 5.0.1, two brokers, one bookie, and Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29

### Variation

The medians of two invocations of each command differed by up to 3% in unbatched rows and up to
8% in batched rows.

### Results

Handled is the rate until the callback has handled the last message. Acked is the rate until the
topic stats show nothing left to acknowledge. Both are the median of the runs, in msg/s, with the
slowest and fastest in parentheses.

Busy is the share of the traced run, from releasing the consumers to the last message handled,
that each Pulsar process spent running, for those at 1% or more. Broker is `Pulsar.Broker`, a
connection, and Worker is `Pulsar.Consumer.Worker`, a consumer's worker, with one figure per
process.

| Batching | Payload | Consumers | Connections per broker | Handled | Acked | Busy |
|---|--:|--:|--:|--:|--:|---|
| No | 128 B | 1 | 1 | 44,899 (44,298–45,782) | 44,899 (44,298–45,257) | Broker 85%, Worker 6% |
| No | 128 B | 1 | 4 | 45,097 (44,938–45,715) | 45,095 (44,409–45,715) | Broker 85%, Worker 6% |
| No | 128 B | 4 | 1 | 43,591 (42,708–43,898) | 42,495 (41,857–42,809) | Broker 84%, Worker 1/1/1/1% |
| No | 128 B | 4 | 4 | 131,290 (128,926–135,511) | 129,342 (125,030–135,508) | Broker 87/87/86/85%, Worker 10/9/9/8% |
| No | 1,024 B | 1 | 1 | 41,397 (40,841–41,474) | 41,115 (40,840–41,415) | Broker 85%, Worker 7% |
| No | 1,024 B | 1 | 4 | 41,469 (41,356–42,343) | 41,469 (41,131–42,033) | Broker 84%, Worker 7% |
| No | 1,024 B | 4 | 1 | 39,526 (38,195–40,591) | 39,133 (37,573–39,883) | Broker 84%, Worker 2/2/2/2% |
| No | 1,024 B | 4 | 4 | 83,901 (77,872–86,196) | 83,899 (77,871–86,193) | Broker 61/60/59/57%, Worker 6/5/5/5% |
| Yes | 128 B | 1 | 1 | 538,102 (483,967–571,633) | 538,027 (483,926–571,576) | Worker 64%, Broker 25% |
| Yes | 128 B | 1 | 4 | 541,044 (522,732–603,074) | 541,012 (522,717–603,003) | Worker 63%, Broker 24% |
| Yes | 128 B | 4 | 1 | 1,087,301 (980,792–1,101,761) | 1,087,239 (980,689–1,101,674) | Broker 43%, Worker 32/32/31/30% |
| Yes | 128 B | 4 | 4 | 1,026,276 (992,152–1,085,114) | 1,026,037 (991,414–1,084,957) | Worker 30/30/28/28%, Broker 12/12/11/11% |
| Yes | 1,024 B | 1 | 1 | 186,048 (184,161–188,011) | 186,045 (184,159–188,003) | Worker 20%, Broker 13% |
| Yes | 1,024 B | 1 | 4 | 186,695 (179,745–189,220) | 186,692 (179,743–189,218) | Worker 21%, Broker 14% |
| Yes | 1,024 B | 4 | 1 | 193,089 (159,494–202,822) | 193,088 (159,492–202,820) | Broker 13%, Worker 5/5/5/4% |
| Yes | 1,024 B | 4 | 4 | 201,846 (172,629–206,880) | 201,823 (172,623–206,877) | Worker 5/5/5/5%, Broker 4/4/4/4% |

- Without batching, each connection is about 85% busy. Four consumers drain no faster than one
  over a single connection, and two to three times faster over four connections. With 1,024 B
  messages over four connections, each connection is about 60% busy.
- With batching, a single consumer's worker is the busiest process. Four consumers double the
  rate of 128 B messages, over one connection or four.
- Batched 1,024 B messages stay near 200,000 msg/s, about 200 MB/s, while no Pulsar process is
  more than 21% busy.
