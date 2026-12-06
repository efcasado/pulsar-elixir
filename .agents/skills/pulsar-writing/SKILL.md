---
name: pulsar-writing
description: Draft or edit concise technical prose for pulsar-elixir, including guides, module and function documentation, code comments, and pull request descriptions.
---

# Technical writing in pulsar-elixir

- Check the code, tests, and nearby docs before describing behavior. Use the names callers see and
  state the conditions that matter. Say what starts asynchronously, what signals readiness, and
  what happens on failure when those distinctions affect the reader.
- In API docs, explain what callers need to use the API. Include an example when it clarifies
  configuration, ordering, or a result the signature alone cannot show. Follow the
  [PR template](../../../.github/pull_request_template.md) and open its Description with the problem
  and what changes.
- Cut introductions that announce the next heading, summaries that repeat the previous paragraph,
  and adjectives that stand in for behavior. Keep the author's terminology and voice when editing.
- Write user docs for someone using the library. Leave out contributor workflows and notes about
  migrating a past local setup.
- For code comments, follow `AGENTS.md` and the
  [deslop examples](../deslop/SKILL.md#examples-from-past-reviews).

Further reading: [Writing Clearly and Concisely](https://github.com/softaworks/agent-toolkit/tree/main/skills/writing-clearly-and-concisely).
