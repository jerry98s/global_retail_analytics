---
name: sync-branches
description: Port a specified shared change between Retail's local-testing-version and main while preserving branch-specific runtime wiring.
disable-model-invocation: true
---

# Sync Retail branches

1. Establish the source and target revisions and exact change requested. Use
   `git worktree list` and `git status --short --branch`; read each checkout's
   `AGENTS.md`. A plan or comparison request is read-only. Preserve unrelated
   files and never blanket-merge the branches.
2. Port shared hunks (contracts, transformations, and their tests) only. Keep
   Docker, short Flink windows, and DuckDB wiring on `local-testing-version`;
   preserve `main`'s MSK, Glue/S3, Spectrum, and cloud deployment settings.
   Treat mixed files, including `AGENTS.md`, hunk by hunk.
3. Check affected DAGs, WAP ownership, source declarations, consumer exports or
   bridges, and CI stubs on the target branch. Adapt to its implementation
   instead of copying a mirror blindly.
4. Use `.agents/skills/verify-data-pipeline/SKILL.md` in the target checkout.
   Report revisions, ported files, intentional differences, and checks actually
   run. Do not commit, push, or deploy unless that action was requested.
