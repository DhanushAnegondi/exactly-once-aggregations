"""Claude Code hook: append one JSON line per tool call / subagent event to ledger/trace.jsonl.

Never blocks and never fails the session: any error is swallowed after a best-effort note to stderr.
The tracer agent reads this file to audit which agent used which skill, tool and model.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]  # real path, even when reached through a symlink
OUT = ROOT / "ledger" / "trace.jsonl"
MAX = 240


def summarize(tool: str, data: dict) -> str:
    if tool == "Bash":
        return data.get("command", "")[:MAX]
    if tool in {"Read", "Write", "Edit"}:
        return data.get("file_path", "")
    if tool == "Skill":
        return f"skill={data.get('skill')}"
    if tool in {"Agent", "Task"}:
        return f"type={data.get('subagent_type')} model={data.get('model')} desc={data.get('description')}"
    return json.dumps(data, default=str)[:MAX]


def main() -> None:
    event = json.load(sys.stdin)
    tool = event.get("tool_name", "")
    response = event.get("tool_response")
    failed = event.get("hook_event_name") == "PostToolUseFailure" or (
        isinstance(response, dict) and bool(response.get("is_error") or response.get("interrupted"))
    )
    row = {
        "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "event": event.get("hook_event_name"),
        "session": (event.get("session_id") or "")[:8],
        "agent_id": event.get("agent_id"),
        "agent_type": event.get("agent_type") or "lead",
        "tool": tool or None,
        "input": summarize(tool, event.get("tool_input") or {}) if tool else None,
        "ok": False if failed else (None if response is None else True),
        "error": str(event.get("error"))[:MAX] if event.get("error") else None,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({k: v for k, v in row.items() if v is not None}) + "\n")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # a tracing failure must never break the session
        print(f"trace hook: {exc}", file=sys.stderr)
    sys.exit(0)
