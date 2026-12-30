"""Reference SQLite database helpers (WAL, savepoint-reentrant BEGIN IMMEDIATE, strict UTC)."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import sqlite3
import threading

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS topics (
    topic TEXT PRIMARY KEY,
    partition_count INTEGER NOT NULL,
    compacted INTEGER NOT NULL DEFAULT 0,
    created_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    msg_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    msg_key TEXT,
    payload TEXT NOT NULL,
    headers_json TEXT NOT NULL DEFAULT '{}',
    is_tombstone INTEGER NOT NULL DEFAULT 0,
    producer_id TEXT,
    producer_epoch INTEGER,
    seq_no INTEGER,
    status TEXT NOT NULL DEFAULT 'published',
    created_at_utc TEXT NOT NULL,
    UNIQUE(topic, partition_id, offset),
    FOREIGN KEY (topic) REFERENCES topics(topic)
);

CREATE TABLE IF NOT EXISTS delayed_retries (
    retry_id TEXT PRIMARY KEY,
    msg_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    attempt INTEGER NOT NULL,
    visible_at_utc TEXT NOT NULL,
    status TEXT NOT NULL,
    dispatched_at_utc TEXT,
    FOREIGN KEY (topic) REFERENCES topics(topic)
);

CREATE TABLE IF NOT EXISTS producers (
    producer_id TEXT PRIMARY KEY,
    epoch INTEGER NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT -1,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS compaction_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    retained_count INTEGER NOT NULL,
    removed_count INTEGER NOT NULL,
    purged_tombstones INTEGER NOT NULL,
    kept_tombstones INTEGER NOT NULL,
    high_watermark INTEGER NOT NULL,
    compacted_at_utc TEXT NOT NULL,
    FOREIGN KEY (topic) REFERENCES topics(topic)
);

CREATE TABLE IF NOT EXISTS dlq_entries (
    dlq_id TEXT PRIMARY KEY,
    msg_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    msg_key TEXT,
    payload TEXT NOT NULL,
    headers_json TEXT NOT NULL DEFAULT '{}',
    error_code TEXT NOT NULL,
    error_detail TEXT NOT NULL,
    status TEXT NOT NULL,
    replay_count INTEGER NOT NULL DEFAULT 0,
    quarantined_at_utc TEXT NOT NULL,
    replayed_at_utc TEXT,
    FOREIGN KEY (topic) REFERENCES topics(topic)
);

CREATE TABLE IF NOT EXISTS dlq_replay_runs (
    replay_key TEXT PRIMARY KEY,
    replayed_dlq_ids_json TEXT NOT NULL,
    new_msg_ids_json TEXT NOT NULL,
    count INTEGER NOT NULL,
    replayed_at_utc TEXT NOT NULL
);
"""

_TX_LOCK = threading.Lock()
_TX_DEPTH = {}


def get_connection(db_path):
    conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_schema(conn):
    conn.executescript(SCHEMA_SQL)


def is_strict_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def normalize_utc(ts_str):
    if not isinstance(ts_str, str) or not ts_str.strip():
        raise ValueError("timestamp must be a non-empty ISO-8601 string")
    raw = ts_str.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"invalid ISO-8601 timestamp: {ts_str}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"naive timestamp without timezone offset is forbidden: {ts_str}")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def add_seconds_utc(ts_str, seconds):
    if not is_strict_int(seconds) or seconds < 0:
        raise ValueError("seconds must be a non-negative strict integer")
    norm = normalize_utc(ts_str)
    dt = datetime.fromisoformat(norm[:-1] + "+00:00") + timedelta(seconds=seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


@contextmanager
def transaction(conn):
    cid = id(conn)
    with _TX_LOCK:
        depth = _TX_DEPTH.get(cid, 0)
        _TX_DEPTH[cid] = depth + 1
    sp_name = f"sp_{depth}"
    started_tx = False
    try:
        if depth == 0 and not conn.in_transaction:
            conn.execute("BEGIN IMMEDIATE")
            started_tx = True
        else:
            conn.execute(f"SAVEPOINT {sp_name}")
        yield conn
        if started_tx:
            conn.execute("COMMIT")
        else:
            conn.execute(f"RELEASE SAVEPOINT {sp_name}")
    except Exception:
        try:
            if started_tx:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            else:
                conn.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                conn.execute(f"RELEASE SAVEPOINT {sp_name}")
        except sqlite3.Error:
            pass
        raise
    finally:
        with _TX_LOCK:
            nd = _TX_DEPTH.get(cid, 1) - 1
            if nd <= 0:
                _TX_DEPTH.pop(cid, None)
            else:
                _TX_DEPTH[cid] = nd
