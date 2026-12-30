"""Baseline stub for Feature 2: Key-ordered tombstone-safe log compaction."""


def compact_partition(
    conn,
    topic,
    partition_id,
    active_head_window=0,
    tombstone_retention_before_utc=None,
    as_of_utc="2026-06-05T00:00:00Z",
):
    raise NotImplementedError("Feature 2: compact_partition not implemented in baseline")
