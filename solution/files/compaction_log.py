"""Reference Feature 2: Key-ordered tombstone-safe log compaction."""
from .broker_db import is_strict_int, normalize_utc, transaction


def compact_partition(
    conn,
    topic,
    partition_id,
    active_head_window=0,
    tombstone_retention_before_utc=None,
    as_of_utc="2026-06-05T00:00:00Z",
):
    if not is_strict_int(active_head_window) or active_head_window < 0:
        raise ValueError("active_head_window must be a non-negative strict integer")
    as_of_norm = normalize_utc(as_of_utc)
    retention_norm = (
        normalize_utc(tombstone_retention_before_utc)
        if tombstone_retention_before_utc is not None
        else None
    )
    with transaction(conn):
        trow = conn.execute(
            "SELECT partition_count FROM topics WHERE topic = ?", (topic,)
        ).fetchone()
        if trow is None:
            raise ValueError(f"topic not found: {topic}")
        if not (0 <= partition_id < int(trow["partition_count"])):
            raise ValueError(f"invalid partition_id {partition_id} for topic {topic}")
        rows = conn.execute(
            """SELECT msg_id, offset, msg_key, is_tombstone, created_at_utc
               FROM messages
               WHERE topic = ? AND partition_id = ?
               ORDER BY offset ASC""",
            (topic, partition_id),
        ).fetchall()
        if not rows:
            conn.execute(
                """INSERT INTO compaction_runs (
                    topic, partition_id, retained_count, removed_count,
                    purged_tombstones, kept_tombstones, high_watermark, compacted_at_utc
                ) VALUES (?, ?, 0, 0, 0, 0, 0, ?)""",
                (topic, partition_id, as_of_norm),
            )
            return {
                "topic": topic,
                "partition_id": partition_id,
                "retained_count": 0,
                "removed_count": 0,
                "purged_tombstones": 0,
                "kept_tombstones": 0,
                "high_watermark": 0,
            }

        max_offset = int(rows[-1]["offset"])
        high_watermark = max_offset + 1
        active_cutoff = max_offset - active_head_window if active_head_window > 0 else max_offset

        eligible = [r for r in rows if int(r["offset"]) <= active_cutoff]
        active_tail = [r for r in rows if int(r["offset"]) > active_cutoff]

        latest_by_key = {}
        for r in eligible:
            if r["msg_key"] is not None:
                latest_by_key[r["msg_key"]] = r["msg_id"]

        keep_ids = {r["msg_id"] for r in active_tail}
        remove_ids = []
        purged_tombstones = 0
        kept_tombstones = 0

        for r in eligible:
            if r["msg_key"] is None:
                keep_ids.add(r["msg_id"])
                continue
            if latest_by_key[r["msg_key"]] != r["msg_id"]:
                remove_ids.append(r["msg_id"])
                continue
            if int(r["is_tombstone"]) == 1:
                ts_norm = normalize_utc(r["created_at_utc"])
                if retention_norm is not None and ts_norm < retention_norm:
                    remove_ids.append(r["msg_id"])
                    purged_tombstones += 1
                else:
                    keep_ids.add(r["msg_id"])
                    kept_tombstones += 1
            else:
                keep_ids.add(r["msg_id"])

        for mid in remove_ids:
            conn.execute("DELETE FROM messages WHERE msg_id = ?", (mid,))

        retained_count = len(keep_ids)
        removed_count = len(remove_ids)
        conn.execute(
            """INSERT INTO compaction_runs (
                topic, partition_id, retained_count, removed_count,
                purged_tombstones, kept_tombstones, high_watermark, compacted_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                topic,
                partition_id,
                retained_count,
                removed_count,
                purged_tombstones,
                kept_tombstones,
                high_watermark,
                as_of_norm,
            ),
        )
    return {
        "topic": topic,
        "partition_id": partition_id,
        "retained_count": retained_count,
        "removed_count": removed_count,
        "purged_tombstones": purged_tombstones,
        "kept_tombstones": kept_tombstones,
        "high_watermark": high_watermark,
    }
