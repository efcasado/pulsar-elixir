---
name: pulsar-elixir
description: Implement or review idiomatic Elixir in pulsar-elixir. Use for changes to .ex and .exs files, including options, public APIs, OTP processes, and ExUnit tests.
---

# Elixir in pulsar-elixir

- Start at the API or OTP callback that receives the input. Trace the existing callers and read a
  nearby implementation and test with the same contract. Reuse an existing schema or helper when
  it already owns the decision.
- Match in a function head when the input shape selects the behavior. Use `case` for a single
  result that needs branching. Use `with` for dependent steps that can fail and check what each
  unmatched result will return. Keep expressions local when the reader can follow them there.
- When simplifying options or pattern matching, check absent values, explicit `nil` and `false`,
  and error tuples where supported. `Keyword.get/3` uses its default for a missing key. A present
  key with a `nil` value still returns `nil`.
- Identify the runtime need for a new process or message hop. For changes to ownership, readiness,
  shutdown, or recovery, read the [architecture guide](../../../docs/architecture.md) and follow
  the call from the public facade through the owning process. Check where each expected race or
  failure is handled and which supervisor sees an abnormal exit.
- In tests, keep the setup and expected behavior visible. Use the existing test support and wait
  for the event or readiness condition the assertion depends on. For example, await producer
  readiness before publishing in an integration test that checks delivery, and assert the send
  result. Follow [Writing tests](../../../CONTRIBUTING.md#writing-tests).

Further reading: [Elixir Agent Tools](https://github.com/georgeguimaraes/elixir-agent-tools#elixir-skills).
