"""Reference Feature 3: Monotonic producer epoch fencing & atomic batches."""
import json

from .broker_db import is_strict_int, normalize_utc, transaction
from .pub_sub import publish_message


class ProducerFencedError(ValueError):
    """Raised when a producer supplies a stale, future, or unknown epoch."""


def _row_to_msg(row):
    d = dict(row)
    d["headers"] = json.loads(d.pop("headers_json") or "{}")
    return d


def get_producer(conn, producer_id):
    row = conn.execute("SELECT * FROM producers WHERE producer_id = ?", (producer_id,)).fetchone()
    return dict(row) if row else None


def register_producer(conn, producer_id, as_of_utc):
    as_of_norm = normalize_utc(as_of_utc)
    if not isinstance(producer_id, str) or not producer_id.strip():
        raise ValueError("producer_id must be a non-empty string")
    pid = producer_id.strip()
    with transaction(conn):
        existing = conn.execute(
            "SELECT epoch FROM producers WHERE producer_id = ?", (pid,)
        ).fetchone()
        if existing is not None:
            new_epoch = int(existing["epoch"]) + 1
            conn.execute(
                "UPDATE producers SET epoch = ?, last_seq = -1, updated_at_utc = ? WHERE producer_id = ?",
                (new_epoch, as_of_norm, pid),
            )
        else:
            conn.execute(
                "INSERT INTO producers (producer_id, epoch, last_seq, updated_at_utc) VALUES (?, 1, -1, ?)",
                (pid, as_of_norm),
            )
        row = conn.execute("SELECT * FROM producers WHERE producer_id = ?", (pid,)).fetchone()
    return dict(row)


def publish_transactional(
    conn,
    topic,
    partition_id,
    producer_id,
    producer_epoch,
    seq_no,
    msg_key,
    payload,
    as_of_utc,
    is_tombstone=False,
    headers=None,
):
    as_of_norm = normalize_utc(as_of_utc)
    if not is_strict_int(producer_epoch) or producer_epoch < 1:
        raise ValueError("producer_epoch must be a strict integer >= 1")
    if not is_strict_int(seq_no) or seq_no < 0:
        raise ValueError("seq_no must be a strict integer >= 0")
    with transaction(conn):
        prod = conn.execute(
            "SELECT * FROM producers WHERE producer_id = ?", (producer_id,)
        ).fetchone()
        if prod is None:
            raise ProducerFencedError(f"unregistered producer: {producer_id}")
        cur_epoch = int(prod["epoch"])
        if producer_epoch != cur_epoch:
            raise ProducerFencedError(
                f"fenced epoch {producer_epoch} != current {cur_epoch} for {producer_id}"
            )
        last_seq = int(prod["last_seq"])
        if seq_no <= last_seq:
            existing = conn.execute(
                """SELECT * FROM messages
                   WHERE producer_id = ? AND producer_epoch = ? AND seq_no = ?""",
                (producer_id, producer_epoch, seq_no),
            ).fetchone()
            if existing is not None:
                res = _row_to_msg(existing)
                res["idempotent_duplicate"] = True
                return res
            raise ValueError(f"stale seq_no {seq_no} with no matching record")
        if seq_no != last_seq + 1:
            raise ValueError(f"out-of-order seq_no: expected {last_seq + 1}, got {seq_no}")
        msg = publish_message(
            conn,
            topic,
            partition_id,
            msg_key,
            payload,
            headers=headers,
            created_at_utc=as_of_norm,
            is_tombstone=is_tombstone,
            producer_id=producer_id,
            producer_epoch=producer_epoch,
            seq_no=seq_no,
        )
        conn.execute(
            "UPDATE producers SET last_seq = ?, updated_at_utc = ? WHERE producer_id = ?",
            (seq_no, as_of_norm, producer_id),
        )
    msg["idempotent_duplicate"] = False
    return msg


def commit_producer_batch(conn, producer_id, producer_epoch, records, as_of_utc):
    as_of_norm = normalize_utc(as_of_utc)
    published = []
    with transaction(conn):
        for rec in records:
            msg = publish_transactional(
                conn,
                rec["topic"],
                rec["partition_id"],
                producer_id,
                producer_epoch,
                rec["seq_no"],
                rec.get("msg_key"),
                rec["payload"],
                as_of_norm,
                is_tombstone=rec.get("is_tombstone", False),
                headers=rec.get("headers"),
            )
            published.append(msg)
    return published
