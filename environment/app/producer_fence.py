"""Baseline stub for Feature 3: Monotonic producer epoch fencing."""


class ProducerFencedError(ValueError):
    """Raised when a producer supplies a stale, future, or unknown epoch."""


def get_producer(conn, producer_id):
    row = conn.execute("SELECT * FROM producers WHERE producer_id = ?", (producer_id,)).fetchone()
    return dict(row) if row else None


def register_producer(conn, producer_id, as_of_utc):
    raise NotImplementedError("Feature 3: register_producer not implemented in baseline")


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
    raise NotImplementedError("Feature 3: publish_transactional not implemented in baseline")


def commit_producer_batch(conn, producer_id, producer_epoch, records, as_of_utc):
    raise NotImplementedError("Feature 3: commit_producer_batch not implemented in baseline")
