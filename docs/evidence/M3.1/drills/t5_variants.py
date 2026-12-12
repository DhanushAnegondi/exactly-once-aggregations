import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "scripts"))
import chaos
import drill
from chaos import CONFLICT_SQL, compose, sh

from obskit.flink import job_status

AGG_SINK = "    (\n        aggs.map(serialize_agg"
LATE_SINK = "    (\n        aggs.get_side_output(LATE)"
EXECUTE = "    env.execute("
WORK = ROOT / "logs/M3.1-drills"


def variants(source: str) -> dict[str, str]:
    agg, late, end = source.index(AGG_SINK), source.index(LATE_SINK), source.index(EXECUTE)
    return {
        "reordered": source[:agg] + source[late:end] + source[agg:late] + source[end:],
        "no_late_sink": source[:late] + source[end:],
    }


def submit(job: str, savepoint: str, allow_non_restored: bool = False) -> subprocess.CompletedProcess:
    flag = ["--allowNonRestoredState"] if allow_non_restored else []
    cmd = compose("exec", "-T", "-e", "KAFKA_BOOTSTRAP=kafka:19092", "jobmanager", "flink", "run", "--detached", "-s", savepoint, *flag, "--python", job, "--pyFiles", "/opt/streamagg/src")
    return subprocess.run(cmd, check=False, cwd=ROOT, capture_output=True, text=True)


def stop(client: httpx.Client) -> str:
    return drill.savepoint_path(sh(compose("exec", "-T", "jobmanager", "flink", "stop", "--savepointPath", "file:///flink/savepoints", job_status(client).jid)))


def settled(client: httpx.Client, old_jid: str) -> tuple[str, str]:
    def moved() -> bool:
        job = job_status(client)
        return job.jid != old_jid and job.state in {"RUNNING", "FAILED"}

    try:
        chaos.wait(moved, "no new job", time.sleep, timeout_s=180, step_s=3)
    except TimeoutError:
        return old_jid, "NO_NEW_JOB"
    job = job_status(client)
    if job.state == "RUNNING":
        chaos.wait(lambda: checkpointed_after_restore(client, job.jid), "no completed checkpoint after the restore", time.sleep, timeout_s=300, step_s=3)
    return job.jid, job.state


def latest(client: httpx.Client, jid: str) -> dict:
    return client.get(f"/jobs/{jid}/checkpoints").json().get("latest") or {}


def checkpointed_after_restore(client: httpx.Client, jid: str) -> bool:
    last = latest(client, jid)
    return (last.get("completed") or {}).get("id", -1) > (last.get("restored") or {}).get("id", -1)


def restored(client: httpx.Client, jid: str) -> str:
    return (latest(client, jid).get("restored") or {}).get("external_path", "")


def root_exception(client: httpx.Client, jid: str) -> str:
    body = client.get(f"/jobs/{jid}/exceptions").json()
    text = (body.get("exceptionHistory", {}).get("entries") or [{}])[0].get("stacktrace") or body.get("root-exception") or ""
    return next((line for line in text.splitlines() if "map" in line.lower() or "state" in line.lower()), text.splitlines()[0] if text else "")


def tail(proc: subprocess.CompletedProcess) -> str:
    lines = [line for line in (proc.stdout + proc.stderr).splitlines() if line.strip()]
    hit = [line for line in lines if "allowNonRestoredState" in line or "Cannot map" in line or "JobID" in line]
    return (hit or lines[-1:] or [""])[0][:300]


def main(capture: Path) -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    sh(compose("exec", "-T", "jobmanager", "mkdir", "-p", "/flink/variants"))
    jobs = {}
    for name, text in variants((ROOT / "src/streamagg/flink_job.py").read_text()).items():
        local = WORK / f"flink_job_{name}.py"
        local.write_text(text)
        sh(compose("cp", str(local), f"jobmanager:/flink/variants/{local.name}"))
        jobs[name] = f"/flink/variants/{local.name}"
    results = []
    with httpx.Client(base_url=chaos.FLINK_URL, timeout=10) as client:
        trades, replay = drill.start(client, capture, {})
        drill.new_checkpoint(client)
        old = job_status(client).jid
        sp1 = stop(client)
        run = submit(jobs["reordered"], sp1)
        jid, state = settled(client, old)
        reordered_ok = run.returncode == 0 and state == "RUNNING" and restored(client, jid) == sp1
        results.append(f"reordered: submit_exit={run.returncode} state={state} restored_from={restored(client, jid)} savepoint={sp1}")
        replay.wait()
        report, _ = chaos.settle(sh, trades)
        conflicts = drill.scalar(sh, CONFLICT_SQL)
        results.append(f"reordered oracle: {report.summary()} serve_version_conflict={conflicts:g}")
        sp2 = stop(client)
        run = submit(jobs["no_late_sink"], sp2)
        jid, state = settled(client, jid)
        refused = state != "RUNNING"
        results.append(f"no_late_sink without flag: submit_exit={run.returncode} state={state} output={tail(run)!r} exception={root_exception(client, jid) if state == 'FAILED' else ''!r}")
        run = submit(jobs["no_late_sink"], sp2, allow_non_restored=True)
        jid, state = settled(client, jid)
        allowed = run.returncode == 0 and state == "RUNNING" and restored(client, jid) == sp2
        results.append(f"no_late_sink --allowNonRestoredState: submit_exit={run.returncode} state={state} restored_from={restored(client, jid)}")
        sp3 = stop(client)
        sh(["make", "job", f"CHECKPOINT={sp3}"])
        jid, state = settled(client, jid)
        results.append(f"back to flink_job.py: state={state} restored_from={restored(client, jid)}")
    print("\n".join(results))
    ok = reordered_ok and report.ok and conflicts == 0 and refused and allowed and state == "RUNNING"
    print(drill.verdict("savepoint_variants", ok, f"reordered_restored={reordered_ok} {report.summary()} conflicts={conflicts:g} removed_refused={refused} removed_allowed={allowed}"))
    return int(not ok)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
