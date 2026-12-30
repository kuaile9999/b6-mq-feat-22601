"""Reference pub/sub module preserving legacy v1 contracts under transactions."""
from datetime import datetime, timezone
import json
import uuid

from .broker_db import normalize_utc, transaction

V1_MESSAGE_KEYS = (
    "msg_id",
    "topic",
    "partition_id",
    "offset",
    "msg_key",
    "payload",
    "headers",
    "status",
    "created_at_utc",
)


def _row_to_msg(row):
    if row is None:
        return None
    d = dict(row)
    d["headers"] = json.loads(d.pop("headers_json") or "{}")
    return d


def list_topics(conn):
    rows = conn.execute("SELECT * FROM topics ORDER BY topic ASC").fetchall()
    return [dict(r) for r in rows]


def get_partition_watermark(conn, topic, partition_id):
    row = conn.execute(
        "SELECT MAX(offset) AS mx FROM messages WHERE topic = ? AND partition_id = ?",
        (topic, partition_id),
    ).fetchone()
    return (int(row["mx"]) + 1) if row and row["mx"] is not None else 0


def publish_message(
    conn,
    topic,
    partition_id,
    msg_key,
    payload,
    headers=None,
    created_at_utc=None,
    is_tombstone=False,
    producer_id=None,
    producer_epoch=None,
    seq_no=None,
):
    ts = (
        normalize_utc(created_at_utc)
        if created_at_utc is not None
        else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    with transaction(conn):
        trow = conn.execute(
            "SELECT partition_count FROM topics WHERE topic = ?", (topic,)
        ).fetchone()
        if trow is None:
            raise ValueError(f"topic not found: {topic}")
        if not (0 <= partition_id < int(trow["partition_count"])):
            raise ValueError(f"invalid partition_id {partition_id} for topic {topic}")
        offset = get_partition_watermark(conn, topic, partition_id)
        msg_id = f"MSG-{uuid.uuid4().hex[:12].upper()}"
        headers_json = json.dumps(headers or {}, sort_keys=True)
        conn.execute(
            """INSERT INTO messages (
                msg_id, topic, partition_id, offset, msg_key, payload, headers_json,
                is_tombstone, producer_id, producer_epoch, seq_no, status, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'published', ?)""",
            (
                msg_id,
                topic,
                partition_id,
                offset,
                msg_key,
                payload,
                headers_json,
                1 if is_tombstone else 0,
                producer_id,
                producer_epoch,
                seq_no,
                ts,
            ),
        )
        row = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
    return _row_to_msg(row)


def consume_partition(conn, topic, partition_id, from_offset=0, limit=100):
    rows = conn.execute(
        """SELECT * FROM messages
           WHERE topic = ? AND partition_id = ? AND offset >= ?
           ORDER BY offset ASC LIMIT ?""",
        (topic, partition_id, from_offset, limit),
    ).fetchall()
    return [_row_to_msg(r) for r in rows]


def ack_message(conn, msg_id):
    with transaction(conn):
        row = conn.execute("SELECT msg_id FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
        if row is None:
            raise ValueError(f"message not found: {msg_id}")
        conn.execute("UPDATE messages SET status = 'acked' WHERE msg_id = ?", (msg_id,))
        updated = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
    return _row_to_msg(updated)
