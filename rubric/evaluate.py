"""Executable 4-dimension Rubric + Blocking Criteria scorer for BrokerStream."""
import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

PKG_ROOT = Path(__file__).resolve().parent.parent
ALLOWED_APP_FILES = {
    "__init__.py",
    "broker_db.py",
    "seed_data.py",
    "pub_sub.py",
    "retry_router.py",
    "compaction_log.py",
    "producer_fence.py",
    "dlq_replay.py",
}
STDLIB_NAMES = set(getattr(sys, "stdlib_module_names", ()))
SECRET_PATS = [r"ghp_", r"github_pat_", r"cph_", r"/data/user/0/", r"13581818640"]


def _sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _run_tests(workspace):
    env = dict(os.environ, BROKERSTREAM_TEST_ROOT=str(workspace))
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "unittest", "discover", "-s", str(PKG_ROOT / "tests"), "-v"],
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    out = proc.stdout + "\n" + proc.stderr
    passed_prefixes = set()
    failed_prefixes = set()
    for line in out.splitlines():
        m_ok = re.match(r"^(test_\d+)_\w+\s+.*\.\.\.\s+ok$", line)
        if m_ok:
            passed_prefixes.add(m_ok.group(1))
        m_fail = re.match(r"^(?:FAIL|ERROR):\s+(test_\d+)_\w+", line)
        if m_fail:
            failed_prefixes.add(m_fail.group(1))
    return proc.returncode, passed_prefixes, failed_prefixes


def _inspect_static(workspace, baseline):
    app_dir = Path(workspace) / "app"
    base_app = Path(baseline) / "app"
    seed_ok = _sha256(app_dir / "seed_data.py") == _sha256(base_app / "seed_data.py")
    actual_files = {p.name for p in app_dir.iterdir() if p.is_file() and not p.name.endswith(".pyc")}
    no_extra = actual_files.issubset(ALLOWED_APP_FILES) and actual_files == ALLOWED_APP_FILES

    ast_ok = True
    stdlib_ok = True
    bare_except = False
    secret_hit = False
    for pyf in sorted(app_dir.glob("*.py")):
        src = pyf.read_text(encoding="utf-8")
        try:
            tree = ast.parse(src, filename=pyf.name, feature_version=(3, 11))
        except SyntaxError:
            ast_ok = False
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    if STDLIB_NAMES and top not in STDLIB_NAMES:
                        stdlib_ok = False
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                top = node.module.split(".")[0]
                if STDLIB_NAMES and top not in STDLIB_NAMES:
                    stdlib_ok = False
            elif isinstance(node, ast.ExceptHandler) and node.type is None:
                bare_except = True
        for pat in SECRET_PATS:
            if re.search(pat, src):
                secret_hit = True
    return {
        "seed_data_unchanged": seed_ok,
        "no_unexpected_files": no_extra,
        "python_311_ast_ok": ast_ok,
        "stdlib_imports_only": stdlib_ok,
        "clean_hygiene": (not bare_except) and (not secret_hit),
    }


def evaluate(workspace, baseline):
    rubric = json.loads((PKG_ROOT / "rubric" / "rubric.json").read_text(encoding="utf-8"))
    blocking = json.loads((PKG_ROOT / "rubric" / "blocking_criteria.json").read_text(encoding="utf-8"))
    rc, passed_ids, failed_ids = _run_tests(workspace)
    static = _inspect_static(workspace, baseline)
    static["v1_contracts_intact"] = all(f"test_{i:02d}" in passed_ids for i in range(1, 9))
    static["seed_and_v1_ok"] = static["seed_data_unchanged"] and static["v1_contracts_intact"]

    dim_scores = {}
    raw_total = 0
    for dim in rubric["dimensions"]:
        d_score = 0
        details = {}
        for crit in dim["criteria"]:
            if "tests" in crit:
                hits = sum(1 for t in crit["tests"] if t in passed_ids)
                pts = round(crit["points"] * hits / len(crit["tests"]), 2)
            else:
                pts = crit["points"] if static.get(crit["check"], False) else 0
            details[crit["id"]] = {"points": pts, "max": crit["points"]}
            d_score += pts
        d_score = round(d_score, 2)
        dim_scores[dim["id"]] = {"score": d_score, "max": dim["weight"], "criteria": details}
        raw_total += d_score
    raw_total = round(raw_total, 2)

    blocking_results = []
    blocking_failed = []
    for bc in blocking["criteria"]:
        if "tests" in bc:
            ok = all(t in passed_ids for t in bc["tests"])
        else:
            ok = bool(static.get(bc["check"], False))
        blocking_results.append({"id": bc["id"], "label": bc["label"], "passed": ok})
        if not ok:
            blocking_failed.append(bc["id"])

    final_score = 0 if blocking_failed else raw_total
    return {
        "task_id": rubric["task_id"],
        "tests_passed": len(passed_ids),
        "tests_failed_or_errored": len(failed_ids),
        "unittest_exit_code": rc,
        "raw_score": raw_total,
        "final_score": final_score,
        "max_score": rubric["max_score"],
        "dimensions": dim_scores,
        "blocking_criteria": blocking_results,
        "blocking_failed": blocking_failed,
        "static_checks": static,
        "passed": (not blocking_failed) and final_score == rubric["max_score"],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", required=True)
    ap.add_argument("--baseline", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    report = evaluate(args.workspace, args.baseline)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "tests_passed": report["tests_passed"],
        "raw_score": report["raw_score"],
        "final_score": report["final_score"],
        "blocking_failed": report["blocking_failed"],
        "passed": report["passed"],
    }))


if __name__ == "__main__":
    main()
