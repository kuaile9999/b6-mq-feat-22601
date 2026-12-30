"""Baseline v1 SQLite database helpers (non-reentrant tx, unnormalized UTC)."""
from contextlib import contextmanager
import sqlite3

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


def get_connection(db_path):
    conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_schema(conn):
    conn.executescript(SCHEMA_SQL)


@contextmanager
def transaction(conn):
    conn.execute("BEGIN")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def is_strict_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def normalize_utc(ts_str):
    """Baseline v1 leaves timestamps unnormalized (buggy)."""
    return str(ts_str).strip()


def add_seconds_utc(ts_str, seconds):
    raise NotImplementedError("add_seconds_utc not implemented in baseline")
