---
name: pulsar-tdd
description: Develop a pulsar-elixir feature or bug fix test-first in small observable steps. Use when writing a regression before a fix or implementing new behavior one passing test at a time.
---

# Test-first development in pulsar-elixir

1. Pick one behavior that a caller can observe. Name the entry point, input or event, and expected
   result. Write the test by the rules in [Writing tests](../../../CONTRIBUTING.md#writing-tests).
2. Run the focused test first and check that it fails for the expected reason. If it already
   passes, check whether the behavior already exists or the assertion misses the problem.
3. Make the smallest production change that satisfies the behavior and run the same test. Add a
   test for the next required behavior when it provides new evidence.
4. After the new behavior is covered, use [deslop](../deslop/SKILL.md) to simplify the change. Run the
   relevant suite, including the integration directory when the change adds or edits one of its tests.

The test-first approach draws on [Matt Pocock's TDD skill](https://github.com/mattpocock/skills/blob/main/skills/engineering/tdd/SKILL.md).
