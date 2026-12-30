"""12-mutant semantic validation harness for BrokerStream (b6_mq_feat_22601)."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

PKG_ROOT = Path(__file__).resolve().parent.parent

MUTANTS = [
    ("M01", "retry_router.py", "early retry visibility bypass",
     "if vis_norm <= as_of_norm:", "if True:"),
    ("M02", "retry_router.py", "skip max_attempts DLQ escalation",
     "if attempt > max_attempts:", "if False and attempt > max_attempts:"),
    ("M03", "retry_router.py", "wrong exponential backoff cap",
     "return min(max_delay_sec, delay)", "return delay"),
    ("M04", "compaction_log.py", "resurrect older value over tombstone",
     'if latest_by_key[r["msg_key"]] != r["msg_id"]:',
     'if False and latest_by_key[r["msg_key"]] != r["msg_id"]:'),
    ("M05", "compaction_log.py", "drop keyless messages during compaction",
     'if r["msg_key"] is None:\n                keep_ids.add(r["msg_id"])',
     'if r["msg_key"] is None:\n                remove_ids.append(r["msg_id"])'),
    ("M06", "compaction_log.py", "compact active head window",
     "active_cutoff = max_offset - active_head_window if active_head_window > 0 else max_offset",
     "active_cutoff = max_offset"),
    ("M07", "producer_fence.py", "zombie producer epoch accepted",
     'if producer_epoch != cur_epoch:',
     'if False and producer_epoch != cur_epoch:'),
    ("M08", "producer_fence.py", "duplicate idempotent seq published twice",
     'if seq_no <= last_seq:',
     'if False and seq_no <= last_seq:'),
    ("M09", "producer_fence.py", "partial batch commit leak",
     "def commit_producer_batch(conn, producer_id, producer_epoch, records, as_of_utc):\n    as_of_norm = normalize_utc(as_of_utc)\n    published = []\n    with transaction(conn):",
     "def commit_producer_batch(conn, producer_id, producer_epoch, records, as_of_utc):\n    as_of_norm = normalize_utc(as_of_utc)\n    published = []\n    if True:"),
    ("M10", "dlq_replay.py", "non-idempotent replay_key double publish",
     "if replay_key is not None:\n            prev = conn.execute(",
     "if False and replay_key is not None:\n            prev = conn.execute("),
    ("M11", "dlq_replay.py", "truncate original DLQ headers",
     "merged_headers = dict(orig_headers)",
     "merged_headers = {}"),
    ("M12", "broker_db.py", "UTC offset skew",
     'return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")',
     'return dt.replace(tzinfo=None).strftime("%Y-%m-%dT%H:%M:%SZ")'),
]


def _run_suite(test_root):
    env = dict(os.environ, BROKERSTREAM_TEST_ROOT=str(test_root))
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "unittest", "discover", "-s", str(PKG_ROOT / "tests"), "-v"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    out = proc.stdout + "\n" + proc.stderr
    m = re.search(r"FAILED \((?:failures=(\d+))?(?:,\s*)?(?:errors=(\d+))?\)", out)
    failures = int(m.group(1)) if m and m.group(1) else 0
    errors = int(m.group(2)) if m and m.group(2) else 0
    killed_by = sorted(set(re.findall(r"^(?:FAIL|ERROR): (test_\d+_\w+)", out, re.MULTILINE)))
    return proc.returncode, failures, errors, killed_by


def main():
    results = []
    killed_count = 0
    for mid, filename, desc, old, new in MUTANTS:
        with tempfile.TemporaryDirectory() as td:
            app_dir = Path(td) / "app"
            shutil.copytree(PKG_ROOT / "environment" / "app", app_dir)
            for src in (PKG_ROOT / "solution" / "files").glob("*.py"):
                shutil.copy2(src, app_dir / src.name)
            target = app_dir / filename
            text = target.read_text(encoding="utf-8")
            if old not in text:
                raise RuntimeError(f"Mutant {mid} snippet missing in {filename}")
            target.write_text(text.replace(old, new, 1), encoding="utf-8")
            rc, failures, errors, killed_by = _run_suite(td)
            killed = rc != 0
            if killed:
                killed_count += 1
            results.append({
                "id": mid,
                "file": filename,
                "description": desc,
                "killed": killed,
                "failures": failures,
                "errors": errors,
                "killed_by": killed_by,
            })
            print(f"{mid} {filename:18s} ({desc:42s}) -> {'KILLED' if killed else 'SURVIVED'} ({len(killed_by)} tests)")

    summary = {
        "total": len(MUTANTS),
        "killed": killed_count,
        "kill_rate_pct": round(100.0 * killed_count / len(MUTANTS), 1),
        "mutants": results,
    }
    (PKG_ROOT / "audit" / "mutation_report.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"MUTATION_SUMMARY: {killed_count}/{len(MUTANTS)} killed ({summary['kill_rate_pct']}%)")
    if killed_count != len(MUTANTS):
        sys.exit(1)


if __name__ == "__main__":
    main()
