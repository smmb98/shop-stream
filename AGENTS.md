# AGENTS.md

Working agreement for AI agents in this repository. Read docs/context.md first.

## Session start

1. Read docs/context.md only.
2. State the plan and the exact files you expect to touch, then work.

One phase per session, one commit per phase, on dev or another non-main branch.

After each phase completes, keep the following docs fresh:
- docs/context.md — project status, completed/remaining phases, stack, working rules
- docs/history.md — phase log (append completed phase; mark remaining)
- docs/infra-log.md — compose structure, pinned images, volumes, healthchecks, verification commands
- docs/map.md — task → files index and phase status
- docs/phaseN.md — what/how-to-run/verify/5 questions for the just-completed phase

## Find files, don't explore

- docs/map.md is the task → files index. Use it before any glob.
- grep for a symbol, then read ±40 lines around the hit.
- Never read a whole file over ~150 lines.
- Build output is never source.

## Non-negotiables

- Never push or merge to main.

## Docs map

| Task | Read |
| --- | --- |
| Status, commands, decisions | docs/context.md |
| Phase log (completed / remaining) | docs/history.md |
| Compose structure, images, volumes, healthchecks | docs/infra-log.md |
| Which file? / task → files index | docs/map.md |
| Phase build/run/verify/5 questions | docs/phaseN.md |
| Beginner-friendly teaching lessons | docs/lessons/ (00-start-here.md, phase N files, glossary.md) |
