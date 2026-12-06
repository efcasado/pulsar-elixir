---
name: pulsar-writing
description: Draft or edit concise technical prose for pulsar-elixir, including guides, module and function documentation, comments that explain a design constraint, and pull request descriptions.
---

# Technical writing in pulsar-elixir

- Check the code, tests, and nearby docs before describing behavior. Use the names callers see and
  state the conditions that matter. Say what starts asynchronously, what signals readiness, and
  what happens on failure when those distinctions affect the reader.
- In API docs, explain what callers need to use the API. Include an example when it clarifies
  configuration, ordering, or a result the signature alone cannot show. In a PR description, open
  with the problem and what changes, then use the [PR template](../../../.github/pull_request_template.md).
- Cut introductions that announce the next heading, summaries that repeat the previous paragraph,
  and adjectives that stand in for behavior. Keep the author's terminology and voice when editing.
- Keep an inline comment when it records a reason a reader cannot infer locally. For example, the
  comment above `publish_async/3` in `lib/pulsar/producer.ex` explains how the monitor alias drops
  late replies. A comment saying that the function monitors the worker adds nothing to the call.

Further reading: [Writing Clearly and Concisely](https://github.com/softaworks/agent-toolkit/tree/main/skills/writing-clearly-and-concisely).
