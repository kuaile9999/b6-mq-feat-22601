"""Reference Feature 4: Selective idempotent DLQ replay preserving full headers."""
import json
import uuid

from .broker_db import is_strict_int, normalize_utc, transaction
from .pub_sub import publish_message


def _row_to_dlq(row):
    if row is None:
        return None
    d = dict(row)
    d["headers"] = json.loads(d.pop("headers_json") or "{}")
    return d


def list_dlq(conn, topic=None, error_code=None, status=None):
    clauses, params = [], []
    if topic is not None:
        clauses.append("topic = ?")
        params.append(topic)
    if error_code is not None:
        clauses.append("error_code = ?")
        params.append(error_code)
    if status is not None:
        clauses.append("status = ?")
        params.append(status)
    sql = "SELECT * FROM dlq_entries"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY dlq_id ASC"
    return [_row_to_dlq(r) for r in conn.execute(sql, params).fetchall()]


def send_to_dlq(conn, msg_id, error_code, error_detail, as_of_utc):
    as_of_norm = normalize_utc(as_of_utc)
    if not isinstance(error_code, str) or not error_code.strip():
        raise ValueError("error_code must be a non-empty string")
    with transaction(conn):
        msg = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
        if msg is None:
            raise ValueError(f"message not found: {msg_id}")
        dlq_id = f"DLQ-{msg_id}-{uuid.uuid4().hex[:8].upper()}"
        conn.execute(
            """INSERT INTO dlq_entries (
                dlq_id, msg_id, topic, partition_id, msg_key, payload, headers_json,
                error_code, error_detail, status, replay_count, quarantined_at_utc, replayed_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'quarantined', 0, ?, NULL)""",
            (
                dlq_id,
                msg_id,
                msg["topic"],
                msg["partition_id"],
                msg["msg_key"],
                msg["payload"],
                msg["headers_json"] or "{}",
                error_code.strip(),
                str(error_detail),
                as_of_norm,
            ),
        )
        conn.execute("UPDATE messages SET status = 'dead_lettered' WHERE msg_id = ?", (msg_id,))
        row = conn.execute("SELECT * FROM dlq_entries WHERE dlq_id = ?", (dlq_id,)).fetchone()
    return _row_to_dlq(row)


def replay_dlq(
    conn,
    topic=None,
    error_code=None,
    limit=50,
    replay_key=None,
    as_of_utc="2026-06-05T00:00:00Z",
):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(limit) or limit <= 0:
        raise ValueError("limit must be a positive strict integer")
    with transaction(conn):
        if replay_key is not None:
            prev = conn.execute(
                "SELECT * FROM dlq_replay_runs WHERE replay_key = ?", (replay_key,)
            ).fetchone()
            if prev is not None:
                return {
                    "replayed_dlq_ids": json.loads(prev["replayed_dlq_ids_json"]),
                    "new_msg_ids": json.loads(prev["new_msg_ids_json"]),
                    "count": int(prev["count"]),
                    "replay_key": replay_key,
                    "idempotent_hit": True,
                    "as_of_utc": prev["replayed_at_utc"],
                }
        clauses = ["status = 'quarantined'"]
        params = []
        if topic is not None:
            clauses.append("topic = ?")
            params.append(topic)
        if error_code is not None:
            clauses.append("error_code = ?")
            params.append(error_code)
        params.append(limit)
        rows = conn.execute(
            f"SELECT * FROM dlq_entries WHERE {' AND '.join(clauses)} ORDER BY dlq_id ASC LIMIT ?",
            params,
        ).fetchall()
        replayed_ids = []
        new_msg_ids = []
        for row in rows:
            orig_headers = json.loads(row["headers_json"] or "{}")
            new_count = int(row["replay_count"]) + 1
            merged_headers = dict(orig_headers)
            merged_headers["x-dlq-replayed-from"] = row["dlq_id"]
            merged_headers["x-dlq-error-code"] = row["error_code"]
            merged_headers["x-replay-count"] = new_count
            new_msg = publish_message(
                conn,
                row["topic"],
                int(row["partition_id"]),
                row["msg_key"],
                row["payload"],
                headers=merged_headers,
                created_at_utc=as_of_norm,
            )
            conn.execute(
                """UPDATE dlq_entries
                   SET status = 'replayed', replay_count = ?, replayed_at_utc = ?
                   WHERE dlq_id = ?""",
                (new_count, as_of_norm, row["dlq_id"]),
            )
            replayed_ids.append(row["dlq_id"])
            new_msg_ids.append(new_msg["msg_id"])
        if replay_key is not None:
            conn.execute(
                """INSERT INTO dlq_replay_runs (
                    replay_key, replayed_dlq_ids_json, new_msg_ids_json, count, replayed_at_utc
                ) VALUES (?, ?, ?, ?, ?)""",
                (
                    replay_key,
                    json.dumps(replayed_ids),
                    json.dumps(new_msg_ids),
                    len(replayed_ids),
                    as_of_norm,
                ),
            )
    return {
        "replayed_dlq_ids": replayed_ids,
        "new_msg_ids": new_msg_ids,
        "count": len(replayed_ids),
        "replay_key": replay_key,
        "idempotent_hit": False,
        "as_of_utc": as_of_norm,
    }
