---
name: pulsar-review
description: Independently review a pulsar-elixir pull request, branch, or uncommitted diff against the requested behavior and repository conventions. Use for the read-only adversarial review after cleanup.
---

# Review a change in pulsar-elixir

1. Confirm what is under review. Use the supplied diff or identify the requested base and include
   the task's relevant working-tree files. Take the requirements from the user's request, issue, or
   design notes. State any missing context that limits a conclusion about scope.
2. Check the requested behavior. Look for an omitted requirement, a behavior change outside the
   request, or a regression in an existing caller. Follow the actual path and construct a concrete
   input or event sequence that would expose each suspected problem.
3. Check project conventions. Use [AGENTS.md](../../../AGENTS.md), the relevant portion of
   [CONTRIBUTING.md](../../../CONTRIBUTING.md), and nearby code. For OTP changes, check ownership,
   failure propagation, and recovery against the [architecture guide](../../../docs/architecture.md).
4. Challenge unnecessary complexity even when the code works and the tests pass. Apply the
   [deslop](../deslop/SKILL.md) checks to the whole changed path. For each simplification you
   propose, name what can be removed and explain how the simpler version preserves the contract,
   including who handles failures.
5. Check whether the tests would catch the reported problem. Follow
   [Writing tests](../../../CONTRIBUTING.md#writing-tests), especially what the test observes and
   which event makes the assertion meaningful.

Report actionable findings first, with a changed file and line, the expected behavior, and the
conditions under which the problem occurs. Report a breach of a repository rule, such as a
comment or helper that deslop would remove, as a finding and cite the rule. Treat preferences no
rule covers as suggestions. Keep the checkout read-only and let the author make and verify the
changes. If a hook asks for a cleanup pass, reply that the review is read-only.

The review approach draws on [Matt Pocock's code review skill](https://github.com/mattpocock/skills/blob/main/skills/engineering/code-review/SKILL.md).
