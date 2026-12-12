# consumer_drain.exs results

The commit that last changed the Results table is the revision measured.
[bench/README.md](../README.md#recording-results) says when to update this file.

## Input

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

## Setup

- MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores, 32 GB of
  memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory. The cluster and the
  benchmark share the machine's cores.
- The repository's `docker-compose.yml`: Pulsar 5.0.1, two brokers, one bookie, and Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29

## Variation

The medians of two invocations of each command differed by up to 6% in unbatched rows and up to
15% in batched rows, except batched 128 B messages to one consumer over four connections, which
differed by 31%.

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
| No | 128 B | 1 | 1 | 70,875 (58,878–71,693) | 70,875 (58,876–71,693) | Broker 85%, Worker 49% |
| No | 128 B | 1 | 4 | 71,080 (66,529–71,790) | 71,079 (66,527–71,789) | Broker 85%, Worker 49% |
| No | 128 B | 4 | 1 | 65,440 (64,752–65,935) | 63,894 (63,616–64,922) | Broker 84%, Worker 11/11/11/11% |
| No | 128 B | 4 | 4 | 143,302 (122,953–149,036) | 143,298 (122,949–149,033) | Broker 68/67/66/63%, Worker 38/37/37/35% |
| No | 1,024 B | 1 | 1 | 59,980 (52,938–61,753) | 59,980 (52,937–61,752) | Broker 82%, Worker 45% |
| No | 1,024 B | 1 | 4 | 61,949 (53,978–62,604) | 61,949 (53,977–62,604) | Broker 83%, Worker 45% |
| No | 1,024 B | 4 | 1 | 54,812 (46,160–55,316) | 54,227 (45,586–54,754) | Broker 84%, Worker 12/12/12/11% |
| No | 1,024 B | 4 | 4 | 89,267 (85,541–90,971) | 89,265 (85,540–90,969) | Broker 43/41/41/40%, Worker 24/24/23/22% |
| Yes | 128 B | 1 | 1 | 528,201 (452,977–558,178) | 528,170 (452,960–558,120) | Worker 63%, Broker 17% |
| Yes | 128 B | 1 | 4 | 447,162 (412,051–516,558) | 447,135 (412,019–516,499) | Worker 62%, Broker 17% |
| Yes | 128 B | 4 | 1 | 1,021,995 (972,595–1,062,629) | 1,021,844 (972,496–1,062,452) | Worker 31/31/30/29%, Broker 31% |
| Yes | 128 B | 4 | 4 | 1,067,301 (916,223–1,079,114) | 1,067,173 (916,172–1,078,917) | Worker 35/34/33/33%, Broker 10/10/10/9% |
| Yes | 1,024 B | 1 | 1 | 182,472 (176,273–189,222) | 182,460 (176,268–189,220) | Worker 23%, Broker 12% |
| Yes | 1,024 B | 1 | 4 | 182,556 (175,845–187,666) | 182,549 (175,831–187,657) | Worker 23%, Broker 11% |
| Yes | 1,024 B | 4 | 1 | 197,696 (180,280–201,082) | 197,690 (180,278–201,080) | Broker 13%, Worker 6/6/6/6% |
| Yes | 1,024 B | 4 | 4 | 199,443 (193,558–204,102) | 199,439 (193,548–204,087) | Worker 7/7/7/7%, Broker 4/4/4/4% |

- Without batching, a connection carrying every consumer is about 85% busy, and a single
  consumer's worker 45–49%. Four consumers drain about 8% slower than one over a single
  connection. Over four connections they drain 128 B messages twice as fast as one, with each connection
  63–68% busy, and 1,024 B messages 1.4 times as fast, with no process more than 43% busy.
- With batching, a single consumer's worker is the busiest process. Four consumers drain 128 B
  messages 1.9 times as fast as one over a single connection, and 2.4 times as fast over four.
- Batched 1,024 B messages stay near 200,000 msg/s, about 200 MB/s, while no Pulsar process is
  more than 23% busy.
