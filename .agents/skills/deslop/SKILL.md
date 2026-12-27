---
name: deslop
description: Simplify or review a pulsar-elixir task diff before handoff. Look for unnecessary state, control flow, wrappers, options, fallbacks, and prose while preserving intended behavior.
---

# Clean up the task diff

Review the changes for the current task. Before a commit, include staged, unstaged, and untracked
files from the task. For a PR, use its actual base and include relevant working-tree changes. Leave
unrelated edits outside the cleanup.

- Walk the changed path from its entry point. What could you delete without changing behavior?
  Follow calls through extracted helpers to see whether they simplified the path or just moved
  the complexity.
- Read private helpers at their call sites. Inline a helper that only forwards arguments,
  restates an expression, or repackages a result the caller immediately unpacks. Even with
  one caller, keep a helper that clarifies a rule or limits the scope of a `catch` or `rescue`.
- Check what each state field records. Can two fields disagree about the same fact? Can a single
  value express the valid states?
- Check whether OTP already provides the buffering, scheduling, or recovery the change implements.
  For each catch or rescue, name the expected failure and check that unrelated failures propagate.
- Drop an option the diff adds that no caller needs to change and keep the value in the module
  that uses it. Trace each guard, fallback, retry, and cleanup hook to the caller or failure that
  needs it. Remove the ones you cannot trace.
- Delete a comment unless a reader who knows Elixir and OTP would otherwise get the code wrong.
  Justifications of a standard idiom, restatements of a test name, and descriptions of rejected
  alternatives go. Keep broker quirks, version workarounds, and mechanisms that are not visible
  where they take effect.
- Cut prose that repeats a heading, an earlier sentence, or the code. Cut paragraphs that only
  contributors or a past setup would need from user-facing docs.
- Preserve public return values, option defaults, process ownership, retry and shutdown semantics,
  and the behavior asserted by tests. When removing executable code, check its callers, tests, and
  history first, and run the relevant checks afterwards.

When asked only to review, report findings with file and line references. This pass is part of the
author's work and precedes the [separate review](../../../CONTRIBUTING.md#ai-assisted-contributions).

## Examples from past reviews

In the producer, inline `deliver_at_time(opts)` to show both fields use the same conversion.
Keep `to_timestamp/1` because it handles both milliseconds and a `DateTime`.

```elixir
event_time: to_timestamp(Keyword.get(opts, :event_time)),
deliver_at_time: to_timestamp(Keyword.get(opts, :deliver_at_time))
```

A comment justifying an OTP idiom, flagged as obvious in #164 and removed:

```elixir
# Several clients can sit in one supervision tree, so the id cannot be the module.
@doc false
def child_spec(opts) do
  %{
    id: Keyword.get(opts, :name, :default),
```

An option nobody needed to tune and a private wrapper around it. #164 first moved the 2.x
`:max_backoff` application setting into the broker options, then dropped it in review, so 3.0
caps reconnect backoff at 30 seconds. Before:

```elixir
max_backoff: [
  type: :pos_integer,
  default: 30_000,
  doc: "Longest wait between attempts to reconnect to a broker, in milliseconds."
],

defp next_backoff(%__MODULE__{prev_backoff: prev, max_backoff: max_backoff}) do
  Backoff.next(prev, max_backoff)
end
```

After, `Pulsar.Backoff` holds `@max_backoff 30_000` and the broker calls it directly:

```elixir
wait = Backoff.next(broker.prev_backoff)
```

Cleanup for failures nobody had reported, called unjustified complexity in #290. Before:

```elixir
"managed" ->
  :ok = Fixture.start_pulsar()

  # Finish teardown when IEx stays open, with an exit hook for setup or compile errors.
  started = :atomics.new(1, [])

  cleanup_once = fn _ ->
    if :atomics.compare_exchange(started, 1, 0, 1) == :ok do
      :ok = Fixture.stop_pulsar()
    end
  end

  ExUnit.after_suite(cleanup_once)
  System.at_exit(cleanup_once)
```

After, the suite stops the cluster it started:

```elixir
cleanup =
  case System.get_env("PULSAR_TEST_CLUSTER", "managed") do
    "managed" ->
      :ok = Fixture.start_pulsar()
      &Fixture.stop_pulsar/0

    "external" ->
      fn -> Fixture.delete_namespace(namespace) end

    # ...
  end

ExUnit.after_suite(fn _result -> :ok = cleanup.() end)
```

Comments worth keeping, because the code cannot show them:

```elixir
# Pulsar 5.0.1 wraps both controller handover responses in UnknownError.

# Use the monitor alias as the reply tag so `await/2` receives either the reply or `:DOWN`.
# Demonitoring deactivates the alias, which drops replies that arrive after a timeout.
```

The approach draws on [AI Slop Cleaner](https://github.com/yeachan-heo/oh-my-claudecode/tree/main/skills/ai-slop-cleaner)
and [Addy Osmani's code simplification skill](https://github.com/addyosmani/agent-skills/blob/main/skills/code-simplification/SKILL.md).
