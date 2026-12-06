#!/usr/bin/env bash
# Asks the agent for one deslop pass whenever the task diff has changed since the last pass.
set -euo pipefail

input=$(cat)
cd "$(dirname "$0")/../.."

base=$(git merge-base HEAD upstream/main 2>/dev/null ||
  git merge-base HEAD origin/main 2>/dev/null ||
  git rev-parse HEAD)

index=$(mktemp)
trap 'rm -f "$index"' EXIT
cp "$(git rev-parse --git-path index)" "$index"
GIT_INDEX_FILE=$index git add --all
tree=$(GIT_INDEX_FILE=$index git write-tree)

if git diff --quiet "$base" "$tree"; then
  exit 0
fi

diff_id=$(git diff "$base" "$tree" | git patch-id --stable | cut -d ' ' -f 1)
state=$(git rev-parse --git-path deslop-reviewed)

if [[ $diff_id == "$(cat "$state" 2>/dev/null)" ]]; then
  exit 0
fi

if grep -Eq '"stop_hook_active"[[:space:]]*:[[:space:]]*true' <<<"$input"; then
  printf '%s\n' "$diff_id" >"$state"
  exit 0
fi

printf '{"decision":"block","reason":"%s"}\n' \
  "Before handing off, run the deslop skill (.agents/skills/deslop/SKILL.md) on the changes since $(git rev-parse --short "$base"), including untracked files. Apply the cleanups you confirm, then rerun the checks for code you changed. If nothing needs to change, or you are pausing to ask the user something, say so in one line."
