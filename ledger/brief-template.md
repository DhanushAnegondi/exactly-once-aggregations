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
- First Bash call: `echo TRACE_CONTEXT agent=<type> run_id=<run_id>` (I-005).
- Start every Bash call with `cd <root> &&` (L-022). Scratch files in your scratchpad, never /tmp root.
- Never poll or sleep; wait for notifications (I-006).
- Tests first, hand-derived expectations; RED run before code, then GREEN, one mutation on a committed fix (I-007).
- Before StructuredOutput, check root keys against the schema (L-023).
