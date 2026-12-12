# Benchmarks

Run each one with `mix run bench/<file>`.

| File | Measures | Needs | Results |
|---|---|---|---|
| `decode_stream.exs` | How fast the connection reassembles and decodes a frame split across packets | Nothing | |
| `consumer_drain.exs` | How fast consumers drain a backlog, until the last message is handled and until the broker has every acknowledgement | A broker, such as the test cluster | [results/consumer_drain.md](results/consumer_drain.md) |

## Comparing a change with its base

Results depend on the machine, the resources given to Docker, and whatever else is running. Compare
a change with its base on the same machine, one run after the other, not with the recorded
results.

1. For `consumer_drain.exs`, start the test cluster from your branch with
   `docker compose up -d --wait --wait-timeout 120`, and use it for both revisions.
2. Copy your branch's benchmark into a checkout of the base revision. Run it there, then on your
   branch, with the same toolchain and environment variables.
3. For a change to how consumers share connections, also run both with
   `PULSAR_BENCH_CONNECTIONS=4`, since with one connection every consumer goes through the same
   process.
4. Medians of one revision vary between invocations, by as much as the benchmark's results file
   records. Before you report a difference within that range, run both revisions again,
   alternating between them, and check that it holds.

Include both results under `### Verification` in the PR.

The test cluster's brokers split a namespace bundle when its traffic passes their thresholds, which
these drains can reach. Splitting unloads the topic, and its consumers reconnect and receive their
unacknowledged messages again. `consumer_drain.exs` then stops because it received more messages
than the backlog holds. Run it again.

## Recording results

Each benchmark with recorded results has a file under `results/`. The commit that last changed
its Results table is the revision measured. Update the file only when a change moves the numbers
by more than the variation it records. Run the benchmark as its Input describes, and replace the
Variation and Results in the same pull request.

Results are only comparable on the same setup. To record results from another setup, first
replace the Setup, Variation and Results with `main`'s on that setup, in a pull request of its
own.
