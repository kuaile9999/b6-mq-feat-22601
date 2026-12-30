# BrokerStream — Durable Message Broker Feature Implementation (`b6_mq_feat_22601`)

Original Harbor-format benchmark task for **ClawHunt Order `#22601`** (`B6 Feature Implementation·消息中间件·专家·#13588`): extends a legacy pure-Python/SQLite pub/sub broker (`broker_db.py`, `seed_data.py`, `pub_sub.py`) with **4 coupled production features**:
1. **Delayed & Exponential Retry Topics** (`retry_router.py`): capped exponential backoff, UTC visibility timestamps (`+08:00`/`-05:00`/`Z`), atomic `attempt > max_attempts` DLQ escalation, and 12-thread concurrent zero-double-claim polling.
2. **Key-Ordered Tombstone-Safe Log Compaction** (`compaction_log.py`): latest-value retention per key, keyless preservation, active tail window protection, retention-aware tombstone purging without resurrecting older values, and compaction run audit logs.
3. **Monotonic Producer Epoch Fencing & Atomic Batches** (`producer_fence.py`): stale/zombie producer epoch fencing (`ProducerFencedError`), idempotent `(producer_id, epoch, seq_no)` retries, monotonic sequence checks, concurrent epoch bumping, and all-or-nothing `commit_producer_batch`.
4. **Selective Idempotent DLQ Replay** (`dlq_replay.py`): topic/error-code selective replay, `replay_key` idempotency, full original header preservation plus `x-dlq-*` lineage, and strict legacy v1 pub/sub compatibility.

## Acceptance Criteria Mapping (AC 1–4)

| AC | Requirement | Files & Verified Result |
| :--- | :--- | :--- |
| **AC 1** | Complete Harbor task (spec, env, ref, Rubric, Blocking Criteria) | `task.toml`, `instruction.md`, `environment/`, `solution/`, `tests/`, `rubric/`, `ci/` |
| **AC 2** | Executable Rubric covering code quality, test quality, scope, standards | `rubric/rubric.json` (100 pts), `rubric/blocking_criteria.json` (6 vetoes), `rubric/evaluate.py` (`audit/baseline_grading_report.json` `0/100` veto vs `audit/reference_grading_report.json` `100/100`), `audit/mutation_report.json` (`12/12 KILLED`) |
| **AC 3** | Strong-model trial output & grading | `trial/model_output_and_trace.md`, `trial/model_patch.diff`, `trial/grading_report.json` (`100/100`, `40/40 OK`, 6/6 Blocking PASS) |
| **AC 4** | Provenance & AI-training license | `LICENSE_AND_PROVENANCE.md`, `audit/anticheat_report.json` (`overall_passed: true`, Python 3.11 AST OK), `SHA256SUMS.txt` |

## One-Command Verification

```bash
# 1. Verify file integrity
sha256sum -c SHA256SUMS.txt

# 2. Confirm baseline passes legacy v1 checks (01-08) and fails Rubric Blocking veto (0/100)
BROKERSTREAM_TEST_ROOT="$PWD/environment" bash tests/test.sh "$PWD/environment"
python3 -B rubric/evaluate.py --workspace environment --baseline environment --out /tmp/base_grade.json

# 3. Apply reference solution to clean temp copy (40/40 OK + 100/100 Rubric + 6/6 Blocking PASS)
TMP="$(mktemp -d)" && cp -r environment/app "$TMP/app" && bash solution/solve.sh "$TMP/app"
BROKERSTREAM_TEST_ROOT="$TMP" bash tests/test.sh "$TMP"
python3 -B rubric/evaluate.py --workspace "$TMP" --baseline environment --out "$TMP/ref_grade.json"
rm -rf "$TMP"

# 4. Run 12-mutant validation, anti-cheat (+ Python 3.11 AST), or Docker CI
python3 -B audit/run_mutation_tests.py
python3 -B audit/verify_anticheat.py
bash ci/verify_docker.sh
```

> Ready-to-enable GitHub Actions workflow template lives at `ci/github_actions_verify.yml` (kept under `ci/` because the publishing token carries `public_repo` without `workflow` scope). See `audit/ENVIRONMENT_NOTE.md` for honest host runtime disclosure.
