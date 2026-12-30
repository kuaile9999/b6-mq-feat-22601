"""Anti-cheat, Python 3.11 AST compatibility, secret scan, and multi-seed fuzz audit."""
import ast
import importlib
import json
from pathlib import Path
import random
import re
import shutil
import sys
import tempfile

PKG_ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_PATTERNS = [
    r"ghp_[A-Za-z0-9]{20,}",
    r"github_pat_[A-Za-z0-9_]{20,}",
    r"cph_[A-Za-z0-9]{20,}",
    r"/data/user/0/",
    r"13581818640",
    r"FleetMaintain",
    r"RouteRecover",
    r"17115",
    r"16956",
    r"小鱼破甲",
]


def check_solution_isolation():
    df = (PKG_ROOT / "environment" / "Dockerfile").read_text(encoding="utf-8")
    copies = bool(re.search(r"^\s*(COPY|ADD)\s+.*(solution|tests|rubric)", df, re.MULTILINE | re.IGNORECASE))
    env_app = PKG_ROOT / "environment" / "app"
    artifacts = any("solve.sh" in p.name or "rubric" in p.name for p in env_app.rglob("*"))
    unsolved = "NotImplementedError" in (env_app / "retry_router.py").read_text(encoding="utf-8")
    return {
        "passed": (not copies) and (not artifacts) and unsolved,
        "dockerfile_copies_solution_or_tests": copies,
        "solve_artifacts_in_environment": artifacts,
        "baseline_is_unsolved": unsolved,
    }


def check_python_311_ast():
    py_files = sorted(p for p in PKG_ROOT.rglob("*.py") if "__pycache__" not in p.parts)
    errors = []
    for pf in py_files:
        try:
            ast.parse(pf.read_text(encoding="utf-8"), filename=str(pf.relative_to(PKG_ROOT)), feature_version=(3, 11))
        except SyntaxError as exc:
            errors.append({"file": str(pf.relative_to(PKG_ROOT)), "error": str(exc)})
    return {"passed": len(errors) == 0, "files_checked": len(py_files), "errors": errors}


def check_zero_secrets():
    hits = []
    self_path = Path(__file__).resolve()
    for p in sorted(PKG_ROOT.rglob("*")):
        if not p.is_file() or "__pycache__" in p.parts or p.resolve() == self_path:
            continue
        if p.name in {"SHA256SUMS.txt", "anticheat_report.json", "evaluate.py"} or p.suffix in {".pyc", ".db"}:
            continue
        txt = p.read_text(encoding="utf-8", errors="ignore")
        for pat in FORBIDDEN_PATTERNS:
            if re.search(pat, txt):
                hits.append({"file": str(p.relative_to(PKG_ROOT)), "pattern": pat})
    return {"passed": len(hits) == 0, "hits": hits}


def check_dynamic_fuzz(seeds):
    with tempfile.TemporaryDirectory() as td:
        app_dir = Path(td) / "app"
        shutil.copytree(PKG_ROOT / "environment" / "app", app_dir)
        for src in (PKG_ROOT / "solution" / "files").glob("*.py"):
            shutil.copy2(src, app_dir / src.name)
        sys.path.insert(0, str(td))
        for m in list(sys.modules):
            if m == "app" or m.startswith("app."):
                del sys.modules[m]
        importlib.invalidate_caches()
        db = importlib.import_module("app.broker_db")
        seed_mod = importlib.import_module("app.seed_data")
        pub_sub = importlib.import_module("app.pub_sub")
        retry_router = importlib.import_module("app.retry_router")
        compaction_log = importlib.import_module("app.compaction_log")
        producer_fence = importlib.import_module("app.producer_fence")
        dlq_replay = importlib.import_module("app.dlq_replay")

        for s in seeds:
            rng = random.Random(s)
            conn = db.get_connection(Path(td) / f"fuzz_{s}.db")
            db.init_schema(conn)
            seed_mod.seed_database(conn)

            # Fuzz backoff cap
            base = rng.randint(5, 60)
            cap = base * rng.randint(4, 16)
            att = rng.randint(1, 8)
            assert retry_router.compute_backoff_seconds(att, base, cap) == min(cap, base * (2 ** (att - 1)))

            # Fuzz fencing & compaction
            pid = f"PFZ-{s}"
            p1 = producer_fence.register_producer(conn, pid, "2026-06-05T00:00:00Z")
            p2 = producer_fence.register_producer(conn, pid, "2026-06-05T00:00:01Z")
            assert p2["epoch"] == p1["epoch"] + 1
            m = producer_fence.publish_transactional(
                conn, "inventory.updates", 0, pid, p2["epoch"], 0, f"k-{s}", f"v-{s}", "2026-06-05T00:00:02Z",
                headers={"x-seed": s}
            )
            producer_fence.publish_transactional(
                conn, "inventory.updates", 0, pid, p2["epoch"], 1, f"k-{s}", "", "2026-06-05T00:00:03Z",
                is_tombstone=True
            )
            dlq_replay.send_to_dlq(conn, m["msg_id"], f"ERR_{s}", "fuzz", "2026-06-05T00:00:04Z")
            compaction_log.compact_partition(
                conn, "inventory.updates", 0, tombstone_retention_before_utc="2026-06-05T00:00:05Z"
            )
            assert f"k-{s}" not in [x["msg_key"] for x in pub_sub.consume_partition(conn, "inventory.updates", 0, 0, 50)]
            r1 = dlq_replay.replay_dlq(conn, error_code=f"ERR_{s}", replay_key=f"RK-{s}")
            r2 = dlq_replay.replay_dlq(conn, error_code=f"ERR_{s}", replay_key=f"RK-{s}")
            assert r1["count"] == 1 and r2["idempotent_hit"] is True
            conn.close()
    return {"passed": True, "seeds": seeds}


def main():
    report = {
        "solution_isolation": check_solution_isolation(),
        "python_311_ast_syntax": check_python_311_ast(),
        "zero_secrets_or_pii": check_zero_secrets(),
        "dynamic_multi_seed_fuzz": check_dynamic_fuzz([101, 2026, 77777, 314159, 987654]),
    }
    report["overall_passed"] = all(section["passed"] for section in report.values())
    (PKG_ROOT / "audit" / "anticheat_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if not report["overall_passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
