# Agent guidance

This file contains guidance for coding agents working on `pulsar-elixir`.

Follow [CONTRIBUTING.md](CONTRIBUTING.md) for issues, commit messages, pull request descriptions,
and the required `off_broadway_pulsar` compatibility check. When drafting a PR, use the
[pull request template](.github/pull_request_template.md).

For public API usage, start with `README.md` and the module documentation. Before changing clients,
consumers, producers, readers, brokers, topology, or supervision, read `docs/architecture.md`. It is
the source of truth for process ownership, topology lifecycle, recovery, and failure propagation.

## Design philosophy

Simpler is better. Prefer the idiomatic Elixir/OTP solution that leaves the fewest concepts
to understand. Look for code you can delete within the scope of the change.

- Use pattern matching and direct control flow. Prefer a little duplication to a premature
  abstraction. Keep self-explanatory expressions at the call site. Extract a helper when it
  names a meaningful step, implements a shared rule, or limits where failures are handled.
- Fail fast. Validate inputs at the owning boundary and trust the result internally. Represent state so
  invalid combinations are hard to express. Derive related values from one source of truth.
- Let it crash. Handle expected failures where recovery belongs. Let unexpected failures
  propagate with their original reason and stacktrace. Prefer OTP's supervision and messaging
  primitives over custom lifecycle machinery.

## Before editing

- Read the affected entry point, its callers, and the closest comparable implementation and test.
  Follow their terminology and reuse existing logic that has the same contract.
- Identify the caller or contract that needs each new abstraction, option, guard, default,
  retry, or fallback. Keep a value fixed if no caller needs to change it.
- Comment only what a reader who knows Elixir and OTP would otherwise get wrong, such as a broker
  quirk or a mechanism that is not visible where it takes effect. Do not justify standard idioms,
  restate test names, or describe rejected alternatives. Give docs and PRs the facts readers need
  to use or review the change.

When plausible approaches differ in public behavior, process ownership, recovery, or compatibility,
sketch and [review the design](CONTRIBUTING.md#review-a-design-before-coding) before implementing it.

## Project skills

Use the relevant skill. Read the linked `SKILL.md` directly if your agent does not discover it.

- [pulsar-elixir](.agents/skills/pulsar-elixir/SKILL.md) before implementing or reviewing an Elixir
  change, including OTP and ExUnit changes.
- [pulsar-tdd](.agents/skills/pulsar-tdd/SKILL.md) when developing an observable behavior test-first.
- [pulsar-writing](.agents/skills/pulsar-writing/SKILL.md) when drafting or editing documentation,
  PR descriptions, or longer explanations in code.
- [deslop](.agents/skills/deslop/SKILL.md) to check your code and prose diff before handoff. In
  Claude Code and Codex, a project `Stop` hook asks for this pass when the task diff has changed
  since the last one.
- [pulsar-review](.agents/skills/pulsar-review/SKILL.md) when asked to review a diff or when running
  the independent review after cleanup.

Before submitting AI-generated code, run a separate adversarial review after the cleanup pass.
Use the [CLI examples](CONTRIBUTING.md#run-a-review-from-the-cli) with an available reviewer and
verify the findings yourself.

## Process model and invariants

`pulsar-elixir` is an OTP application and Apache Pulsar client. Process ownership, restart behavior,
failure propagation, and lifecycle semantics are part of the library's public behavior even when
the modules implementing them are internal.

Preserve these invariants from `docs/architecture.md`:

1. A consumer or producer cannot outlive the client context it depends on.
2. Each logical consumer or producer has one registered stable root, even while it has no live
   workers.
3. Partitions and worker pids remain behind the public facade.
4. Starting establishes ownership, not readiness.
5. Consumer and producer failures are isolated from each other.
6. Declared resources are restored automatically; callers restore runtime resources.
7. An abnormal worker exit means failure and propagates upward. A deliberate consumer callback
   completion exits normally from a transient worker and remains stopped.
8. Each logical resource has one worker per topic partition, or per segment it consumes on a scalable topic,
   each under a supervisor of its own that is its restart boundary. Additional consumers on the
   same subscription are separately named resources.

Call out any proposed violation explicitly instead of silently changing the model.

Identify which process owns a failure before adding a catch, monitor, retry, or another process.
Do not add them merely to suppress crashes.

Retry a broker's refusal locally, with `Pulsar.Backoff`, for as long as it lasts, whatever its
reason: restarting into it only loads the broker. Let crashes exhaust and propagate through the
supervision boundaries documented in `docs/architecture.md`. Do not implicitly change that blast
radius.

Consumer workers are transient. Producer workers and every supervision boundary above workers are
permanent. Do not change restart types, introduce `:significant` children, or enable
`:auto_shutdown` without reconciling the change with stable empty topology roots, graceful callback
completion, and failure propagation.

Before changing child specifications, shutdown reasons, links, monitors, trapped exits, retry
classification, or restart intensity, determine:

- which process owns the child;
- which boundary should recover or escalate;
- whether the failure is a broker's refusal, a crash, or deliberate completion;
- whether the logical resource must remain addressable;
- whether sibling resources should be affected; and
- whether declared resources must be recreated after recovery.

An exit of `:normal`, `:shutdown`, or `{:shutdown, reason}` is successful completion for a transient
child. Preserve linked exit reasons when trapping exits so OTP can retain that distinction.

## Concurrency and public boundaries

Assume a supervised process can terminate between lookup and use. Code at public facades that
interacts with registries, supervisors, broker connections, topology roots, or workers should turn
expected lifecycle races into the documented public result rather than unexpectedly exiting the
caller. Do not assume a pid is still alive merely because a registry or supervisor just returned it.

Avoid `Process.alive?/1` prechecks before using a pid: they cannot make lookup followed by use
safe. Perform the operation and handle expected lifecycle failures at the appropriate public
boundary. Process liveness does not establish connection readiness.

Prefer changing or extending `Pulsar.Client`, `Pulsar.Consumer`, `Pulsar.Producer`, and
`Pulsar.Reader` instead of exposing internal topology modules.

When changing public behavior:

- preserve documented return shapes where possible;
- update typespecs and module or function documentation;
- update relevant guides and examples;
- consider compatibility and upgrade implications; and
- add a changelog entry when appropriate for the release process.

Avoid mixing broad refactors into behavioral fixes unless the refactor materially clarifies the
ownership or lifecycle change.

## Implementation conventions

Follow the formatter and existing code style. Prefer explicit ownership and public error tuples.

Avoid adding runtime dependencies unless they provide clear value that would be difficult or
inappropriate to implement with Elixir/OTP or an existing dependency. Dependency weight and
downstream compatibility matter for a client library.

`lib/pulsar/protocol/binary.ex` is generated from `pulsar.proto`. Do not edit it manually. Use the
protocol-generation tasks in `.mise.toml`.

## Development setup

Tool versions are managed with `mise`:

```bash
mise install
mix deps.get
```

## Verification

At minimum, format the code and run the tests relevant to the change. Tests must compile without
warnings.

Run the static checks used by CI with:

```bash
mix format --check-formatted
MIX_ENV=test mix compile --warnings-as-errors
MIX_ENV=test mix credo --strict
MIX_ENV=test mix dialyzer
```

Run unit tests with:

```bash
mix test --exclude integration --warnings-as-errors
```

Integration tests require Docker.

By default, the integration harness starts and stops the Docker Compose services. To run suites
concurrently on the same Docker host, start the cluster once outside the harness and set
`PULSAR_TEST_CLUSTER=external` for every invocation that shares it. See [Testing](README.md#testing)
for the startup and teardown commands.

Run the full integration suite with the following command.

```bash
mix test --only integration --max-cases 2 --warnings-as-errors
```

While iterating, run the relevant integration directory, for example:

```bash
mix test test/integration/topology --max-cases 2 --warnings-as-errors
mix test test/integration/consumer --max-cases 2 --warnings-as-errors
mix test test/integration/producer --max-cases 2 --warnings-as-errors
```

Before handing off integration test changes, run the relevant integration directory as well as
the focused test. Isolated runs can miss randomized test-order dependencies and state retained
by `setup_all`.

For a change that could affect throughput, such as to `Pulsar.Broker`, `Pulsar.Protocol`, or the
consumer workers, run the relevant benchmark on the base and on the branch, compare them, and
record a significant difference, as [bench/README.md](bench/README.md) describes.

Add or update tests for behavioral changes, written as
[Writing tests](CONTRIBUTING.md#writing-tests) describes. Prefer externally observable behavior
over internal tree assertions unless the tree itself is the behavior under test. For OTP and
supervision changes, consider startup and shutdown, unexpected child termination, restart
exhaustion, broker refusals versus crashes, lookup races, branch or client restarts, stable
logical identity, and isolation between consumer and producer branches.

Avoid tests whose correctness depends mainly on arbitrary sleeps. Prefer messages, monitors,
telemetry, readiness functions, or other observable synchronization.

Avoid introducing `Utils.wait_for/2` or equivalent polling loops. Synchronize on events or readiness
APIs that establish the condition being asserted. A child's `:DOWN` establishes its termination,
not its replacement's readiness.

## Repository map

- `docs/architecture.md` documents process ownership and lifecycle semantics.
- `docs/` contains public feature and upgrade guides.
- `test/unit/` contains isolated tests; `test/integration/` exercises real Pulsar services.
- `test/support/` contains test-only helpers.
- `examples/` contains example applications and usage.
- `bench/` contains benchmarks and how to compare a change with its base.

Keep this file focused on contributor and agent instructions. If ownership or lifecycle semantics
change, update `docs/architecture.md` and retain only the corresponding high-level invariant here.
