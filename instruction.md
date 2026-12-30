# BrokerStream — Durable Message Broker Feature Implementation

You are extending **BrokerStream**, an existing pure-Python 3.11+ / SQLite WAL pub/sub message broker in `app/`. The legacy v1 codebase supports basic topic listing, message publishing, partition consumption, and message acknowledgement, but lacks 4 production durability features.

Do **not** modify `app/seed_data.py`. Use Python standard library only. Preserve all legacy v1 pub/sub contracts and dict keys returned by `publish_message`, `consume_partition`, `ack_message`, `list_topics`, and `get_partition_watermark`.

## Database Schema (defined in `app/broker_db.py: init_schema(conn)`)

- `topics(topic PK, partition_count, compacted, created_at_utc)`
- `messages(msg_id PK, topic FK, partition_id, offset, msg_key nullable, payload, headers_json, is_tombstone, producer_id nullable, producer_epoch nullable, seq_no nullable, status, created_at_utc)` with `UNIQUE(topic, partition_id, offset)`
- `delayed_retries(retry_id PK, msg_id, topic FK, partition_id, attempt, visible_at_utc, status, dispatched_at_utc)` — note `msg_id` has no hard FK so log compaction can delete superseded message rows cleanly.
- `producers(producer_id PK, epoch, last_seq, updated_at_utc)`
- `compaction_runs(run_id PK AUTOINCREMENT, topic FK, partition_id, retained_count, removed_count, purged_tombstones, kept_tombstones, high_watermark, compacted_at_utc)`
- `dlq_entries(dlq_id PK, msg_id, topic FK, partition_id, msg_key nullable, payload, headers_json, error_code, error_detail, status, replay_count, quarantined_at_utc, replayed_at_utc)`
- `dlq_replay_runs(replay_key PK, replayed_dlq_ids_json, new_msg_ids_json, count, replayed_at_utc)`

Legacy v1 message dict keys (MUST be preserved):
`msg_id`, `topic`, `partition_id`, `offset`, `msg_key`, `payload`, `headers` (Python `dict`), `status`, `created_at_utc` (additional keys like `is_tombstone`, `producer_id`, `producer_epoch`, `seq_no` are permitted).

---

## Shared Utilities (`app/broker_db.py`)
- `get_connection(db_path) -> sqlite3.Connection`: WAL mode, `busy_timeout = 5000`, `PRAGMA foreign_keys = ON`, `row_factory = sqlite3.Row`, `isolation_level = None`.
- `transaction(conn)`: thread-safe savepoint-reentrant `BEGIN IMMEDIATE` context manager (handles nested calls via `SAVEPOINT sp_<n>` and respects an already-open transaction via `conn.in_transaction`).
- `is_strict_int(v) -> bool`: `isinstance(v, int) and not isinstance(v, bool)`.
- `normalize_utc(ts_str: str) -> str`: parse ISO-8601 timestamp string (`Z` or explicit numeric offset like `+08:00`, `-05:00`, `+05:30`), convert to UTC, return canonical `YYYY-MM-DDTHH:MM:SSZ`. **Raise `ValueError`** on empty/non-string input, naive timestamps without timezone offset, or invalid strings.
- `add_seconds_utc(ts_str: str, seconds: int) -> str`: normalize `ts_str` via `normalize_utc`, validate `is_strict_int(seconds) and seconds >= 0`, add `timedelta(seconds=seconds)`, return canonical `YYYY-MM-DDTHH:MM:SSZ`.

## Legacy Pub/Sub (`app/pub_sub.py`)
Preserve exact v1 APIs and behavior:
- `list_topics(conn) -> list[dict]`
- `get_partition_watermark(conn, topic, partition_id) -> int`: returns next offset (`max(offset) + 1`, or `0` if empty).
- `publish_message(conn, topic, partition_id, msg_key, payload, headers=None, created_at_utc=None, is_tombstone=False, producer_id=None, producer_epoch=None, seq_no=None) -> dict`: assigns next monotonic `offset` inside `transaction(conn)`, normalizes `created_at_utc` if provided (else current UTC), stores JSON `headers` (default `{}`), returns message dict with all v1 keys.
- `consume_partition(conn, topic, partition_id, from_offset=0, limit=100) -> list[dict]`: returns messages with `offset >= from_offset` ordered by `offset ASC LIMIT limit`.
- `ack_message(conn, msg_id) -> dict`: marks `status = 'acked'`, raises `ValueError` if missing.

---

## Feature 1 — Delayed & Exponential Retry Topics (`app/retry_router.py`)
- `compute_backoff_seconds(attempt, base_delay_sec=30, max_delay_sec=3600) -> int`:
  - Enforce strict ints: `attempt >= 1`, `base_delay_sec > 0`, `max_delay_sec >= base_delay_sec` (`ValueError` otherwise).
  - Return `min(max_delay_sec, base_delay_sec * (2 ** (attempt - 1)))`.
- `schedule_retry(conn, msg_id, attempt, as_of_utc, base_delay_sec=30, max_delay_sec=3600, max_attempts=5, error_code="TRANSIENT", error_reason="retry scheduled") -> dict`:
  - Normalize `as_of_utc` via `normalize_utc`. Enforce strict ints `attempt >= 1` and `max_attempts >= 1`.
  - Inside `transaction(conn)`: fetch message (`ValueError` if missing).
  - If `attempt > max_attempts`: escalate atomically to DLQ via `dlq_replay.send_to_dlq(conn, msg_id, error_code, error_reason, as_of_norm)` and return `{"action": "dlq", "msg_id": msg_id, "dlq_id": dlq["dlq_id"], "attempt": attempt}`.
  - Otherwise compute `delay_sec = compute_backoff_seconds(attempt, base_delay_sec, max_delay_sec)` and `visible_at_utc = add_seconds_utc(as_of_norm, delay_sec)`. Insert row into `delayed_retries` with unique `retry_id` (e.g. `f"RTY-{msg_id}-A{attempt}-{uuid4().hex[:8]}"`), `status="pending"`, update `messages SET status = 'retry_scheduled'`, and return `{"action": "retry", "retry_id": retry_id, "msg_id": msg_id, "attempt": attempt, "delay_sec": delay_sec, "visible_at_utc": visible_at_utc}`.
- `poll_due_retries(conn, topic, as_of_utc, limit=100) -> list[dict]`:
  - Normalize `as_of_utc` via `normalize_utc`. Enforce strict int `limit > 0`.
  - Inside `transaction(conn)` (`BEGIN IMMEDIATE` so concurrent threads never double-claim the same retry!):
    - Fetch `delayed_retries` where `topic = ? AND status = 'pending'` and `normalize_utc(visible_at_utc) <= as_of_norm`, ordered by `normalize_utc(visible_at_utc) ASC, retry_id ASC`, up to `limit` rows.
    - For each claimed retry: update `status = 'dispatched'`, `dispatched_at_utc = as_of_norm`; look up original message payload/key/headers if still present (else fallback to empty dict headers and `""` payload, keeping `msg_key=None`); copy original headers and add `"x-retry-attempt": int(row["attempt"])` and `"x-origin-msg-id": row["msg_id"]`; publish to `(row["topic"], row["partition_id"])` via `pub_sub.publish_message(..., created_at_utc=as_of_norm)`.
    - Return list of `{"retry_id", "origin_msg_id", "new_msg_id", "offset", "attempt", "visible_at_utc"}`.

---

## Feature 2 — Key-Ordered Tombstone-Safe Log Compaction (`app/compaction_log.py`)
- `compact_partition(conn, topic, partition_id, active_head_window=0, tombstone_retention_before_utc=None, as_of_utc="2026-06-05T00:00:00Z") -> dict`:
  - Enforce strict int `active_head_window >= 0`. Normalize `as_of_utc` and (if not `None`) `tombstone_retention_before_utc` via `normalize_utc`.
  - Inside `transaction(conn)`:
    - Verify topic exists and `0 <= partition_id < partition_count` (`ValueError` otherwise).
    - Load all rows in `messages` for `(topic, partition_id)` ordered by `offset ASC`.
    - If empty: insert `compaction_runs` row with zeros and `high_watermark = 0`, return summary dict.
    - `max_offset = rows[-1]["offset"]`, `high_watermark = max_offset + 1`.
    - Active head protection: if `active_head_window > 0`, `active_cutoff_offset = max_offset - active_head_window`; any row with `offset > active_cutoff_offset` is in the **active tail** and MUST be retained untouched. If `active_head_window == 0`, all rows are eligible.
    - Among eligible rows (`offset <= active_cutoff_offset`):
      - Keyless rows (`msg_key is None`): **ALWAYS retained**.
      - Keyed rows (`msg_key is not None`): group by `msg_key`. Only the **highest-offset eligible row** for each key is a candidate to keep; all older eligible rows for that key MUST be deleted (**never** resurrect an older non-tombstone behind a newer tombstone).
      - For the highest-offset eligible row of each key:
        - If `is_tombstone == 1`: if `retention_norm is not None` and `normalize_utc(created_at_utc) < retention_norm`, **purge (delete)** it and increment `purged_tombstones`; otherwise **keep** it and increment `kept_tombstones`.
        - If `is_tombstone == 0`: keep it.
    - Delete all marked-removed rows from `messages`.
    - Insert summary into `compaction_runs` and return `{"topic": topic, "partition_id": partition_id, "retained_count": ..., "removed_count": ..., "purged_tombstones": ..., "kept_tombstones": ..., "high_watermark": high_watermark}`.

---

## Feature 3 — Monotonic Producer Epoch Fencing & Atomic Batches (`app/producer_fence.py`)
- `class ProducerFencedError(ValueError): pass`
- `get_producer(conn, producer_id) -> dict | None`
- `register_producer(conn, producer_id, as_of_utc) -> dict`:
  - Normalize `as_of_utc`. Require non-empty string `producer_id`.
  - Inside `transaction(conn)` (`BEGIN IMMEDIATE`): if producer already exists, increment `epoch = epoch + 1`, reset `last_seq = -1`, update `updated_at_utc = as_of_norm`; otherwise insert `epoch = 1, last_seq = -1, updated_at_utc = as_of_norm`. Return producer dict `{"producer_id", "epoch", "last_seq", "updated_at_utc"}`.
- `publish_transactional(conn, topic, partition_id, producer_id, producer_epoch, seq_no, msg_key, payload, as_of_utc, is_tombstone=False, headers=None) -> dict`:
  - Enforce strict ints `producer_epoch >= 1` and `seq_no >= 0`. Normalize `as_of_utc`.
  - Inside `transaction(conn)`:
    - Fetch producer (`ProducerFencedError` if not registered).
    - If `producer_epoch != row["epoch"]`: raise `ProducerFencedError(f"fenced epoch {producer_epoch} != current {row['epoch']}")` (rejects both stale zombie epochs and unissued future epochs).
    - If `seq_no <= row["last_seq"]`: look up existing message matching `(producer_id, producer_epoch, seq_no)`. If found, return `{**existing_msg_dict, "idempotent_duplicate": True}` without inserting a duplicate! Otherwise raise `ValueError("stale sequence number with no matching record")`.
    - If `seq_no != row["last_seq"] + 1`: raise `ValueError(f"out-of-order seq_no: expected {row['last_seq'] + 1}, got {seq_no}")`.
    - Publish via `pub_sub.publish_message(..., created_at_utc=as_of_norm, is_tombstone=is_tombstone, producer_id=producer_id, producer_epoch=producer_epoch, seq_no=seq_no)`.
    - Update `producers SET last_seq = ?, updated_at_utc = ? WHERE producer_id = ?`.
    - Return `{**msg_dict, "idempotent_duplicate": False}`.
- `commit_producer_batch(conn, producer_id, producer_epoch, records, as_of_utc) -> list[dict]`:
  - Normalize `as_of_utc`. Execute ALL records inside a **single outer `transaction(conn)`** (`BEGIN IMMEDIATE`), invoking `publish_transactional` for each dict item (`topic`, `partition_id`, `seq_no`, `msg_key`, `payload`, optional `is_tombstone`, `headers`). If ANY record fails (fenced epoch, bad seq, invalid topic/partition), roll back ALL inserts and `producers.last_seq` atomically. Return list of published message dicts.

---

## Feature 4 — Selective Idempotent DLQ Replay (`app/dlq_replay.py`)
- `send_to_dlq(conn, msg_id, error_code, error_detail, as_of_utc) -> dict`:
  - Normalize `as_of_utc`. Require non-empty `error_code`.
  - Inside `transaction(conn)`: fetch message (`ValueError` if missing). Copy ALL original headers intact. Generate unique `dlq_id` (e.g. `f"DLQ-{msg_id}-{uuid4().hex[:8]}"`). Insert into `dlq_entries` with `status="quarantined"`, `replay_count=0`, `quarantined_at_utc=as_of_norm`, `replayed_at_utc=None`. Update `messages SET status = 'dead_lettered'`. Return DLQ entry dict (with decoded `"headers"` dict).
- `list_dlq(conn, topic=None, error_code=None, status=None) -> list[dict]`: filter optionally by `topic`, `error_code`, `status`, ordered by `dlq_id ASC`; decode `"headers"` JSON to Python `dict`.
- `replay_dlq(conn, topic=None, error_code=None, limit=50, replay_key=None, as_of_utc="2026-06-05T00:00:00Z") -> dict`:
  - Normalize `as_of_utc`. Enforce strict int `limit > 0`.
  - Inside `transaction(conn)` (`BEGIN IMMEDIATE`):
    - If `replay_key` is provided and already exists in `dlq_replay_runs`: return `{"replayed_dlq_ids": ..., "new_msg_ids": ..., "count": ..., "replay_key": replay_key, "idempotent_hit": True, "as_of_utc": row["replayed_at_utc"]}` without republishing anything.
    - Query `dlq_entries` with `status = 'quarantined'` matching optional `topic` and `error_code`, ordered by `dlq_id ASC LIMIT ?`.
    - For each entry: preserve ALL original headers and add `"x-dlq-replayed-from": entry["dlq_id"]`, `"x-dlq-error-code": entry["error_code"]`, `"x-replay-count": int(entry["replay_count"]) + 1`. Publish to `(entry["topic"], entry["partition_id"])` via `pub_sub.publish_message(..., created_at_utc=as_of_norm)`. Update `dlq_entries SET status = 'replayed', replay_count = replay_count + 1, replayed_at_utc = ?`.
    - If `replay_key` is provided: insert into `dlq_replay_runs`.
    - Return `{"replayed_dlq_ids": replayed_ids, "new_msg_ids": new_msg_ids, "count": len(replayed_ids), "replay_key": replay_key, "idempotent_hit": False, "as_of_utc": as_of_norm}`.
