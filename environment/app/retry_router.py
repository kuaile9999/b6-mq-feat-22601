"""Baseline stub for Feature 1: Delayed & exponential retry topics."""


def compute_backoff_seconds(attempt, base_delay_sec=30, max_delay_sec=3600):
    raise NotImplementedError("Feature 1: compute_backoff_seconds not implemented in baseline")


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
    raise NotImplementedError("Feature 1: schedule_retry not implemented in baseline")


def poll_due_retries(conn, topic, as_of_utc, limit=100):
    raise NotImplementedError("Feature 1: poll_due_retries not implemented in baseline")
