"""Reference Feature 1: Delayed & exponential retry topics with UTC visibility."""
import json
import uuid

from .broker_db import add_seconds_utc, is_strict_int, normalize_utc, transaction
from .dlq_replay import send_to_dlq
from .pub_sub import publish_message


def compute_backoff_seconds(attempt, base_delay_sec=30, max_delay_sec=3600):
    if not is_strict_int(attempt) or attempt < 1:
        raise ValueError("attempt must be a strict integer >= 1")
    if not is_strict_int(base_delay_sec) or base_delay_sec <= 0:
        raise ValueError("base_delay_sec must be a positive strict integer")
    if not is_strict_int(max_delay_sec) or max_delay_sec < base_delay_sec:
        raise ValueError("max_delay_sec must be a strict integer >= base_delay_sec")
    delay = base_delay_sec * (2 ** (attempt - 1))
    return min(max_delay_sec, delay)


def schedule_retry(
    conn,
    msg_id,
    attempt,
    as_of_utc,
    base_delay_sec=30,
    max_delay_sec=3600,
    max_attempts=5,
    error_code="TRANSIENT",
    error_reason="retry scheduled",
):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(attempt) or attempt < 1:
        raise ValueError("attempt must be a strict integer >= 1")
    if not is_strict_int(max_attempts) or max_attempts < 1:
        raise ValueError("max_attempts must be a strict integer >= 1")
    with transaction(conn):
        msg = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
        if msg is None:
            raise ValueError(f"message not found: {msg_id}")
        if attempt > max_attempts:
            dlq = send_to_dlq(conn, msg_id, error_code, error_reason, as_of_norm)
            return {
                "action": "dlq",
                "msg_id": msg_id,
                "dlq_id": dlq["dlq_id"],
                "attempt": attempt,
            }
        delay_sec = compute_backoff_seconds(attempt, base_delay_sec, max_delay_sec)
        visible_at = add_seconds_utc(as_of_norm, delay_sec)
        retry_id = f"RTY-{msg_id}-A{attempt}-{uuid.uuid4().hex[:8].upper()}"
        conn.execute(
            """INSERT INTO delayed_retries (
                retry_id, msg_id, topic, partition_id, attempt, visible_at_utc, status, dispatched_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, 'pending', NULL)""",
            (retry_id, msg_id, msg["topic"], int(msg["partition_id"]), attempt, visible_at),
        )
        conn.execute("UPDATE messages SET status = 'retry_scheduled' WHERE msg_id = ?", (msg_id,))
    return {
        "action": "retry",
        "retry_id": retry_id,
        "msg_id": msg_id,
        "attempt": attempt,
        "delay_sec": delay_sec,
        "visible_at_utc": visible_at,
    }


def poll_due_retries(conn, topic, as_of_utc, limit=100):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(limit) or limit <= 0:
        raise ValueError("limit must be a positive strict integer")
    dispatched = []
    with transaction(conn):
        rows = conn.execute(
            "SELECT * FROM delayed_retries WHERE topic = ? AND status = 'pending'",
            (topic,),
        ).fetchall()
        due = []
        for row in rows:
            vis_norm = normalize_utc(row["visible_at_utc"])
            if vis_norm <= as_of_norm:
                due.append((vis_norm, row["retry_id"], row))
        due.sort(key=lambda item: (item[0], item[1]))
        for vis_norm, retry_id, row in due[:limit]:
            conn.execute(
                "UPDATE delayed_retries SET status = 'dispatched', dispatched_at_utc = ? WHERE retry_id = ?",
                (as_of_norm, retry_id),
            )
            orig = conn.execute(
                "SELECT msg_key, payload, headers_json FROM messages WHERE msg_id = ?",
                (row["msg_id"],),
            ).fetchone()
            if orig is not None:
                msg_key = orig["msg_key"]
                payload = orig["payload"]
                headers = json.loads(orig["headers_json"] or "{}")
            else:
                msg_key = None
                payload = ""
                headers = {}
            headers["x-retry-attempt"] = int(row["attempt"])
            headers["x-origin-msg-id"] = row["msg_id"]
            new_msg = publish_message(
                conn,
                row["topic"],
                int(row["partition_id"]),
                msg_key,
                payload,
                headers=headers,
                created_at_utc=as_of_norm,
            )
            dispatched.append(
                {
                    "retry_id": retry_id,
                    "origin_msg_id": row["msg_id"],
                    "new_msg_id": new_msg["msg_id"],
                    "offset": new_msg["offset"],
                    "attempt": int(row["attempt"]),
                    "visible_at_utc": vis_norm,
                }
            )
    return dispatched
