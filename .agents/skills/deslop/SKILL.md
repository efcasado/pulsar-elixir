---
name: deslop
description: Simplify or review a pulsar-elixir task diff before handoff. Find needless wrappers, speculative branches, comments that narrate code, and repetitive prose while preserving intended behavior.
---

# Clean up the task diff

Review the changes for the current task. Before a commit, include staged, unstaged, and added files
from the task. For a PR, use its actual base and include relevant working-tree changes. Use nearby
code as context and leave unrelated edits outside the cleanup.

- Read each new helper or branch at its call site. Fold a pass-through wrapper into its caller
  when it adds neither a domain name nor a boundary. Trace a defensive branch to the input or
  lifecycle race it handles before removing it. Drop speculative options and unused scaffolding
  introduced by the diff. Remove duplicated state when its source is available at the same
  boundary and replacing it preserves timing and failure behavior.
- Remove comments and prose that repeat the surrounding code, heading, or sentence. Keep reasons
  that affect interpretation, such as a timeout, protocol constraint, or restart boundary. Prefer
  a clearer name or simpler control flow when a comment is compensating for either.
- Compare the cleanup against the pre-cleanup diff. Preserve public return values, option defaults,
  process ownership, retry and shutdown semantics, and the behavior asserted by tests. Run the
  checks relevant to any executable code you changed during the pass.

When asked only to review, report specific findings with file and line references. This pass is
part of the author's work and precedes the [separate review](../../../CONTRIBUTING.md#ai-assisted-contributions).

Further reading: [AI Slop Cleaner](https://github.com/yeachan-heo/oh-my-claudecode/tree/main/skills/ai-slop-cleaner).
