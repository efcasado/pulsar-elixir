# Contributing to pulsar-elixir

Bug fixes, features, tests, and documentation improvements are welcome. Start with the
[README](README.md) for public API usage. Read the [architecture guide](docs/architecture.md)
before changing clients, consumers, producers, readers, brokers, topology, or supervision.

## Issues

Search existing issues before opening one and use a title that describes the problem or goal.
Link relevant documentation, upstream issues, or example repositories and briefly explain how
they relate. [GitHub Issues](https://github.com/efcasado/pulsar-elixir/issues)

- **Questions.** Explain what you're trying to do, show the relevant code or configuration, and
  describe what you've already tried and where you're stuck.
- **Bug reports.** Describe what you expected and what happened. Include the shortest steps to
  reproduce the problem and a minimal code example or reproduction repository when possible.
  List the `pulsar_elixir`, Elixir, Erlang/OTP, and Pulsar broker versions, plus the
  `off_broadway_pulsar` version if relevant. Include relevant client or broker logs and stack
  traces from the failing run when available. Use fenced code blocks and redact credentials and
  private data from anything you share.
- **Feature requests.** Describe the use case, the behavior you'd like, and how it would help.
  Include an example or an existing workaround if it clarifies the request.

If you find an unrelated problem while working on a PR, check for an existing issue and share
the finding with the contributor. When drafting an issue, use a short summary in the project's
terminology and enough evidence for someone else to reproduce or assess the problem.

## Pull requests

Keep each PR focused on one contribution that reviewers can evaluate on its own. Include the
tests, documentation, and supporting changes it needs. Open separate PRs for unrelated work.

The [PR template](.github/pull_request_template.md) starts with `### Description`. In a few
sentences, explain what prompted the change and what it does.

```markdown
### Description

An idle reader can stay open past its configured timeout while it processes flow-control
updates. This change makes the reader close when the timeout expires.
```

When a subtle behavior change or design tradeoff deserves a closer look, add
`#### Notes for reviewers` under `### Description`. Point to the relevant part of the diff and
explain why it matters. If a regression test needs context, describe the failure it catches.

If the PR resolves an issue in this repository, add a line like `Closes #123` to the description
using the issue number. GitHub closes the linked issue when the PR merges into `main`.

Link related issues for context and include reproduction steps or upgrade instructions when they
help explain the change.

Make sure new or existing tests cover behavior changes. Review the documentation and examples,
and update them where needed.

## Writing tests

Tests document how the library behaves, so write them to be read by someone new to the feature.
For a test-first workflow, use [pulsar-tdd](.agents/skills/pulsar-tdd/SKILL.md).

- Start with a unit test for behavior you can exercise in isolation. Use an integration test when
  the observable result depends on a real broker or an interaction the unit setup cannot exercise
  faithfully.
- For a bug fix, drive the failure directly when practical. For a race, trigger the event that opens
  the race window, such as closing a connection. Check that the focused test fails for the reported
  reason before the fix and passes after it. If the original failure cannot be reproduced, record
  what the test establishes.
- Name each test for the behavior it checks, and each `describe` for its subject, such as
  `"a sealed segment's worker"`. If a test needs a comment to be understood, rename or restructure
  it instead. Keep a one-line comment for a number whose origin the reader cannot see, such as a
  broker default.
- Assert on what callers can observe: the messages `Pulsar.Test.Support.DummyConsumer` sends,
  telemetry, and public functions. Assert on process state only when that state is the behavior
  under test.
- Name the values a test expects, such as the topics its workers start on and the messages each
  one receives.
- Reuse and extend the modules in `test/support` before writing a fake of your own. Define a
  module inline only when it fakes the contract of the module under test.
- Synchronize on messages, monitors, telemetry, or readiness functions, not on sleeps or polling.
- Do not assert on an order the system does not guarantee. When a test only means something if
  its keys hash apart, assert that they do.
- Start a resource that is expected to fail on a client of its own, with
  `Utils.start_isolated_client/2`, so its failure cannot reach other tests.
- A change that makes a test easier to read keeps checking everything it checked. Compare the
  test with its previous version before submitting.

## Conventional Commits

We use [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/) for commit
messages and PR titles. We squash-merge each PR into a single commit on `main`, so write the PR
title as the subject for that commit. Release Please uses the commit history to determine version
bumps and generate the changelog.

```text
<type>[(<scope>)][!]: <short description>
```

Choose the type that best describes the change. The optional scope names the affected area,
such as `consumer`, `reader`, or `ci`. Write a short description that starts with a verb.

| Type | Use it for |
| --- | --- |
| `feat` | New functionality |
| `fix` | Bug fixes |
| `perf` | Performance improvements |
| `deps` | Dependency updates, including CI and Docker dependencies |
| `docs` | Documentation changes |
| `style` | Formatting and other code style changes |
| `refactor` | Code restructuring that preserves behavior |
| `test` | Changes to tests or test support |
| `build` | Build system or packaging changes |
| `ci` | CI workflow changes |
| `chore` | Other maintenance |
| `revert` | Reverting an earlier commit |

Examples include `fix(reader): enforce inactivity timeout`, `docs: explain manual flow control`,
and `deps(ci): bump mise-action`. The [release configuration](release-please-config.json) lists
the changelog sections.

For a breaking change, put `!` before the colon in the PR title and explain the impact and
migration steps in the PR description. In a commit message, mark the change with `!` in the
subject or a `BREAKING CHANGE:` footer after a blank line. You can use both.

```text
refactor(producer)!: remove the producer_count option

BREAKING CHANGE: Remove producer_count from producer configuration.
```

## Verification

Install the project toolchain from [`.mise.toml`](.mise.toml). These commands assume `mise` is
active in your shell.

```sh
mise install
mix deps.get
mix format --check-formatted
MIX_ENV=test mix compile --warnings-as-errors
MIX_ENV=test mix credo --strict
MIX_ENV=test mix dialyzer
mix test --exclude integration --warnings-as-errors
```

Run the integration suites relevant to your change. The harness uses Docker Compose to start
and stop Pulsar. To run all integration tests, use
`mix test --only integration --max-cases 2 --warnings-as-errors`.

For a change that could affect throughput, such as to `Pulsar.Broker`, `Pulsar.Protocol`, or the
consumer workers, run the relevant benchmark on its base and on the branch and compare them, as
[bench/README.md](bench/README.md#comparing-a-change-with-its-base) describes. If they differ by
more than the variation the benchmark's results file records, update its results as
[Recording results](bench/README.md#recording-results) describes.

For changes to published documentation, run `mix docs` and check the generated pages and links.

Under `### Verification`, briefly state what any new tests cover. Include the `off_broadway_pulsar`
revision and test result. For failures that also occur on the base revision, name the failures and
cite the base revision. Include other results or pending checks that affect review, such as a
manual reproduction or a benchmark.
Omit routine pass summaries, test counts for standard suites, and lists of review tools used.

### Verify `off_broadway_pulsar` compatibility

Before merging any PR, run the [off_broadway_pulsar](https://github.com/efcasado/off_broadway_pulsar)
test suite against the `pulsar-elixir` checkout containing your changes. Use a separate checkout
of the companion project's `main` branch. In its `mix.exs`, temporarily replace the Hex
dependency on `:pulsar` with a local path dependency.

```elixir
{:pulsar, path: "../pulsar-elixir"},
```

Adjust the path to point to your PR checkout. With Docker running, run these commands from the
companion checkout.

```sh
mise install
mix deps.get
mix test --warnings-as-errors
```

Check that the companion's Hex dependency range accepts the intended Pulsar release. If the
change requires a companion update, test the two changes together and link the `off_broadway_pulsar`
PR under `### Verification`.

## AI-assisted contributions

We welcome and encourage AI-assisted contributions. Use AI to explore the code and draft changes
or tests. You are responsible for everything you submit, including generated code, tests, and
documentation.

Start agent sessions at the repository root. [AGENTS.md](AGENTS.md) gives the coding conventions and
links to the project skills in `.agents/skills`, which Claude Code also finds through `.claude/skills`.
Read the linked skill files from the checkout when your client does not list them.

### Review a design before coding

When plausible approaches differ in public behavior, process ownership, recovery, or compatibility,
write a short sketch before editing. State what callers should observe, which API or process owns
the change, why the proposed approach fits, and what you would test. For a compatibility break,
identify the affected callers and how they can upgrade.

Start a fresh review session with the task, sketch, and relevant code or documentation. Ask for a
concrete sequence that would break the design, a simpler approach that preserves the contract, or a
test that would distinguish the approaches. Try a different model if an important assumption remains
untested. Verify the findings against the repository and revise the sketch when the evidence warrants it.

### Review the diff before handoff

Before handoff, clean up the changed code and prose with [deslop](.agents/skills/deslop/SKILL.md).
Claude Code and Codex run it from a `Stop` hook when the task diff has changed since the last pass.
The hook compares against `upstream/main` when that ref exists, otherwise `origin/main`. Codex
runs the hook in `.codex/hooks.json` once you have reviewed and trusted it with `/hooks`.

An agent runs the hook and reads its instructions from the checked-out branch. Before opening an
agent on someone else's branch, review its changes to `AGENTS.md`, `CLAUDE.md`, `.agents/`,
`.claude/`, and `.codex/`.

When you correct something in review that the agent should have caught, add the before and after
to the examples in `deslop`.

Run a separate adversarial AI review before submitting AI-generated code. We encourage the same
review for other substantive changes. Give the reviewer the task, diff, and
[pulsar-review](.agents/skills/pulsar-review/SKILL.md). Verify the findings yourself and address
the issues you confirm.

Review the full diff yourself. Be able to explain how the change works, why it fits the project,
and what the tests demonstrate. Check generated suggestions against the project's APIs and
documented behavior, run the relevant checks yourself, and be prepared to answer review questions
and make revisions.

### Run a review from the CLI

Run the examples from the repository root with an authenticated CLI. Coding agents with shell
access can use the same commands to start a separate review session. A review takes several
minutes, so an agent should run it in the background.

Codex has built-in commands to select a review target.

```sh
# Review staged, unstaged, and untracked changes before committing.
codex review --disable hooks --uncommitted

# Review the PR against its up-to-date target branch from a clean working tree.
codex review --disable hooks --base origin/main
```

For a focused review, set the prompt and diff function below, then choose one CLI command. Replace
`origin/main` with the up-to-date ref for your PR's target branch if it differs. The first line
takes the task from the open PR. Before opening one, use the commented line instead.

```sh
review_task=$(gh pr view --json title,body --jq '.title + "\n\n" + .body')
# review_task='The requested behavior, or the path to its design note.'
review_prompt="Read .agents/skills/pulsar-review/SKILL.md and use it to review the supplied diff.

Task
$review_task"
```

The function captures branch changes and local edits together. Stage new files you want included
because `git diff` skips untracked files. For staged changes only, use `git diff --cached --` as
the function body.

```sh
capture_review_diff() {
  review_base=$(git merge-base HEAD origin/main) || return
  git diff "$review_base" --
}
```

```sh
# Codex
review_diff=$(capture_review_diff) &&
  printf '%s\n' "$review_diff" |
  codex exec --sandbox read-only --disable hooks "$review_prompt"
```

```sh
# Claude Code
review_diff=$(capture_review_diff) &&
  printf '%s\n' "$review_diff" |
  claude --tools Read,Grep,Glob --disallowedTools 'mcp__*' --settings '{"disableAllHooks":true}' \
    --print "$review_prompt"
```

The Codex and Claude Code commands turn hooks off so the cleanup hook cannot replace the review.

Vibe loads repository instructions and skills from a trusted checkout. For a checkout you have
reviewed, `--trust` grants trust for this run.

```sh
# Mistral Vibe
review_diff=$(capture_review_diff) &&
  printf '%s\n\n%s\n' "$review_prompt" "$review_diff" |
  vibe --trust --enabled-tools read_file --prompt
```

The CLI references explain the available review options.
[Codex](https://learn.chatgpt.com/docs/developer-commands?surface=cli#codex-review) ·
[Claude Code](https://code.claude.com/docs/en/cli-reference) ·
[Mistral Vibe](https://docs.mistral.ai/vibe/code/cli/work-with-cli#programmatic-mode)
