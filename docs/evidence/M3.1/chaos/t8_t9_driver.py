import random
import sys
from pathlib import Path

import httpx

sys.path.insert(0, 'scripts')
import chaos

F = Path('data/capture/live-20261212-from20261212T103400Z40m.jsonl.gz')
rng = random.Random(2)
schedule = [chaos.Kill(rng.uniform(15, 25), t) for _ in range(20) for t in ('taskmanager', 'serve')]
print('schedule delays sum', round(sum(k.delay_s for k in schedule)), flush=True)
with httpx.Client(base_url=chaos.FLINK_URL, timeout=10) as client:
    chaos.reset(chaos.sh, client)
    replay = chaos.start_replay(F, {})
    done = chaos.run_chaos(chaos.sh, client, schedule, Path('docs/evidence/M3.1/chaos/t8-t9-tm20-serve20-seed2.jsonl'), stop=lambda: replay.poll() is not None)
    replay.wait()
print(f'kills done={done} of {len(schedule)} replay_exit={replay.returncode}', flush=True)
sys.exit(int(chaos.finish(chaos.sh, chaos.read_capture(F)) or replay.returncode or done < len(schedule)))
