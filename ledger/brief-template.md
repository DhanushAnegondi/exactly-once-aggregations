# Brief template (max 12 lines; tracer appends rules learned from mistakes)
Goal: <one sentence>
Root: /home/user/Downloads/Vertical/exactly-once-aggregations
Owns: <paths you may write>
Check: <command whose exit code proves done>
Context: PLAN.md row <id>; docs/design.md, docs/interfaces.md
Skills: <from PLAN.md; Skill tool, or Read SKILL.md for poteto-mode/principle-*/tdd>
Return: agent-contract handoff, max 15 lines, list every skill you loaded
Budget: 60 tool calls
TRACE_CONTEXT: run_id=<date-milestone>; parent_agent=lead

## Rules learned (from ledger/lessons.md)
- First Bash call: `echo TRACE_CONTEXT agent=<type> run_id=<run_id>` (I-005). A brief without the TRACE_CONTEXT line is incomplete: add it before spawning (trace 1174, 1178: spawn with no echo).
- Start every Bash call with `cd <root> &&` (L-022). In a worktree spawn, `<root>` is the worktree path, never the main repo; Bash that cds out or runs git there is refused (L-003; trace 557, 634). Scratch files in your scratchpad, never /tmp root.
- Never poll or sleep; wait for notifications (I-006).
- Tests first, hand-derived expectations; RED run before code, then GREEN, one mutation on a committed fix (I-007).
- Before StructuredOutput, check root keys against the schema (L-023).
- Worktree spawns (L-003 repeat, 10 refusals 09:05-10:43): `Root:` above is the main repo only for main-repo spawns. For a worktree spawn set `Root:` to the worktree path and copy that path into every `cd`; a `cd` to the main repo path is refused.
- Skills (I-009 repeat: cicd-engineer skipped cicd-data; pipeline-tester skipped pipeline-testing and poteto-mode in M2.1): load every skill the PLAN row lists before the first code edit, and list each one in the handoff as "loaded: <name>". A missing one is a send-back.
- Read SKILL.md by the main-repo absolute path (L-008), not the worktree path; the Bash guard does not apply to Read.
- Never `pkill -f PATTERN` where PATTERN appears in the same command (L-005 repeat, exit 144 at 10:50:09). Stop a test process by its PID file.
- Budget: at 45 tool calls, stop and hand back the open findings and their file list (L-009; two M1 fix rounds ran 72 and 99 calls).
- Counts from Kafka: read from offset 0 and filter by event time; never seek with `offsets_for_times` (L-011).
- External-provider delegate: write partial files to the worktree as you go; on a quota error stop and return their paths (L-010).
