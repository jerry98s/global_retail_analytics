---
name: local-stack-loop
description: >-
  Points local end-to-end demo requests on Retail main to the
  local-testing-version worktree. Not for verifying a single change.
---

# Local stack loop

The full local fidelity demo lives on `local-testing-version`. Use
`git worktree list` to locate that checkout and follow its `AGENTS.md` and
local-stack-loop skill from its own root. Do not switch a dirty checkout or run
`main`'s legacy local wrapper as a substitute: it lacks `pos-parquet`, `spark`,
and `-DbtSource`. The cloud wrapper is not a local test.

For a narrow check on `main`, use `.agents/skills/verify-data-pipeline/SKILL.md`.
