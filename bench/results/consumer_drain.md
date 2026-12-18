# consumer_drain.exs results

The commit that last changed the Results table is the revision measured.
[bench/README.md](../README.md#recording-results) says when to update this file, and
[how to read it](../README.md#reading-the-consumer-benchmark).

## Input

| Setting | Value |
|---|---|
| Backlog | 1,000,000 messages per topic, filled before the drain is timed |
| Runs | 5 per row, then 1 profiled run for the busy and ACK frames columns |
| Subscription | Shared, from the earliest message, new for every run |
| Acknowledgement | Automatic, with the client's defaults. Each worker flushes its ACKs at 100 distinct entries, where a producer batch counts once, or when it handles a timer set 100 ms after the first ACK it buffers |
| Flow window | 1,000 permits per consumer. When 500 or fewer are left, the consumer grants 500 more, plus any that a batch drew below zero |
| Batching | Producer defaults: up to 100 messages or 131,072 bytes of uncompressed payload per entry, flushed every 10 ms. Here every entry holds up to 100 messages |

```sh
export PULSAR_BENCH_MESSAGES=1000000 PULSAR_BENCH_PROFILE=true
PULSAR_BENCH_CONNECTIONS=1 mix run bench/consumer_drain.exs
PULSAR_BENCH_CONNECTIONS=4 mix run bench/consumer_drain.exs
```

## Setup

- MacBook Pro (MacBookPro18,1), Apple M1 Pro with 8 performance and 2 efficiency cores, 32 GB of
  memory, macOS 27.2.1
- Docker Desktop 4.100.1 (Engine 29.9.3), with 10 CPUs and 16 GB of memory. The cluster and the
  benchmark share the machine's cores.
- The repository's `docker-compose.yml`: Pulsar 5.0.1, two brokers, one bookie, and Oxia 0.16.13
- Elixir 1.20.5, Erlang/OTP 29

## Variation

Across two invocations of each command, the handled medians changed by up to 2.9% in unbatched
rows and 7.2% in batched rows, relative to the first invocation. The ACK wait does not vary
smoothly. It is about 10 ms when every worker's last buffer fills, and up to about 100 ms when
one waits for the rest of its timer. Runs of the same row can land on either side.

## Results

Handled is the rate from releasing the consumers until a callback has handled the last message.
ACK wait runs from that callback until the topic stats show nothing left to acknowledge. Both are
the median of the runs, with the lowest and highest in parentheses.

Busy is the share of the profiled run, through the last message handled, that each Pulsar process
spent running, for those at 1% or more. Broker is `Pulsar.Broker`, a connection, and Worker is
`Pulsar.Consumer.Worker`, a consumer's worker, with one figure per process. ACK frames counts the
frames the workers sent in that run, so it can show full buffers next to waits from timed runs
that ended on a timer.

| Batching | Payload | Consumers | Connections per broker | Handled msg/s | ACK wait ms | Busy | ACK frames |
|---|--:|--:|--:|--:|--:|---|--:|
| No | 128 B | 1 | 1 | 157,752 (154,560–163,462) | 8 (2–13) | Worker 74%, Broker 39% | 10,000 |
| No | 128 B | 1 | 4 | 161,333 (155,487–162,309) | 13 (4–19) | Worker 73%, Broker 38% | 10,000 |
| No | 128 B | 4 | 1 | 222,850 (207,134–227,005) | 110 (105–115) | Broker 58%, Worker 33/33/32/32% | 10,000 |
| No | 128 B | 4 | 4 | 212,162 (200,977–218,304) | 112 (107–116) | Worker 29/29/29/29%, Broker 16/15/15/15% | 10,002 |
| No | 1,024 B | 1 | 1 | 120,029 (118,697–123,726) | 8 (8–11) | Worker 65%, Broker 35% | 10,000 |
| No | 1,024 B | 1 | 4 | 121,369 (120,471–123,756) | 9 (7–14) | Worker 68%, Broker 36% | 10,000 |
| No | 1,024 B | 4 | 1 | 136,280 (133,068–143,510) | 10 (8–12) | Broker 40%, Worker 19/18/18/18% | 10,000 |
| No | 1,024 B | 4 | 4 | 138,715 (134,574–142,785) | 110 (105–113) | Worker 19/19/19/19%, Broker 11/11/11/11% | 10,001 |
| Yes | 128 B | 1 | 1 | 532,994 (476,304–540,565) | 92 (85–101) | Worker 68%, Broker 7% | 109 |
| Yes | 128 B | 1 | 4 | 541,256 (482,310–552,864) | 104 (102–112) | Worker 67%, Broker 7% | 110 |
| Yes | 128 B | 4 | 1 | 1,044,665 (872,442–1,084,793) | 108 (102–111) | Worker 33/33/32/32%, Broker 14% | 111 |
| Yes | 128 B | 4 | 4 | 1,057,430 (1,044,850–1,063,075) | 103 (95–112) | Worker 35/35/35/35%, Broker 4/4/4/4% | 111 |
| Yes | 1,024 B | 1 | 1 | 178,638 (175,712–192,215) | 74 (74–86) | Worker 26%, Broker 7% | 109 |
| Yes | 1,024 B | 1 | 4 | 186,427 (174,792–191,334) | 86 (75–90) | Worker 25%, Broker 7% | 109 |
| Yes | 1,024 B | 4 | 1 | 198,266 (188,298–205,962) | 86 (70–91) | Broker 7%, Worker 7/7/7/7% | 201 |
| Yes | 1,024 B | 4 | 4 | 202,913 (193,393–209,433) | 92 (53–105) | Worker 8/8/8/8%, Broker 2/2/2/2% | 194 |

- Without batching, the workers send about one frame per 100 messages.
- With batching, most drains took about 110 frames, so each frame covered about 9,200 messages.
  Each of four consumers of 1,024 B messages handles about 50,000 messages/s and needs about
  190 ms to fill its buffer, so the timer flushes it first and the frame count roughly doubles.
- A batched drain ends with a partial buffer, which waits for the rest of its timer. Batched
  rows waited 74–108 ms.
