#!/usr/bin/env bash
set -euo pipefail
for path in README.md AGENTS.md CONTRIBUTING.md docs/discovery/ideation.md docs/discovery/assessment.md docs/roadmap.md docs/architecture/adr/README.md specs/001-walking-skeleton/spec.md specs/001-walking-skeleton/plan.md specs/001-walking-skeleton/tasks.md; do
  if [[ ! -s "$path" ]]; then
    echo "::error file=$path::Required document missing or empty"
    exit 1
  fi
done
git diff --check HEAD^ HEAD 2>/dev/null || {
  # Shallow checkouts have no parent; still check the current tree.
  git ls-files --error-unmatch AGENTS.md >/dev/null
}
echo "Repository baseline present."
