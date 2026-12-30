"""Deterministic synthetic fixtures for BrokerStream (zero real customer streams)."""
import json


def seed_database(conn):
    topics = [
        ("orders.events", 2, 0, "2026-01-01T00:00:00Z"),
        ("payments.state", 2, 1, "2026-01-01T00:00:00Z"),
        ("inventory.updates", 1, 1, "2026-01-01T00:00:00Z"),
        ("alerts.audit", 1, 0, "2026-01-01T00:00:00Z"),
    ]
    conn.executemany(
        "INSERT INTO topics (topic, partition_count, compacted, created_at_utc) VALUES (?, ?, ?, ?)",
        topics,
    )

    messages = [
        # orders.events p0 (legacy pub/sub + retry source)
        ("MSG-001", "orders.events", 0, 0, "ord-100", '{"state":"created"}', json.dumps({"x-trace": "tr-101"}), 0, None, None, None, "published", "2026-06-01T08:00:00Z"),
        ("MSG-002", "orders.events", 0, 1, "ord-101", '{"state":"paid"}', json.dumps({"x-trace": "tr-102"}), 0, None, None, None, "retry_scheduled", "2026-06-01T09:00:00Z"),
        ("MSG-003", "orders.events", 0, 2, "ord-102", '{"state":"failed"}', json.dumps({"x-trace": "tr-103", "x-tenant": "t-alpha"}), 0, None, None, None, "dead_lettered", "2026-06-01T10:00:00Z"),
        # orders.events p1
        ("MSG-004", "orders.events", 1, 0, None, '{"event":"heartbeat"}', json.dumps({}), 0, None, None, None, "published", "2026-06-01T11:00:00Z"),
        # payments.state p0 (compaction showcase: duplicates, tombstone, keyless, active tail)
        ("MSG-005", "payments.state", 0, 0, "acct-1", '{"bal":100}', json.dumps({"v": 1}), 0, None, None, None, "published", "2026-04-01T00:00:00Z"),
        ("MSG-006", "payments.state", 0, 1, "acct-1", '{"bal":250}', json.dumps({"v": 2}), 0, None, None, None, "published", "2026-04-02T00:00:00Z"),
        ("MSG-007", "payments.state", 0, 2, "acct-2", '{"bal":50}', json.dumps({"v": 1}), 0, None, None, None, "published", "2026-04-03T00:00:00Z"),
        ("MSG-008", "payments.state", 0, 3, "acct-2", "", json.dumps({"reason": "closed"}), 1, None, None, None, "published", "2026-04-10T00:00:00Z"),
        ("MSG-009", "payments.state", 0, 4, None, '{"audit":"snap"}', json.dumps({}), 0, None, None, None, "published", "2026-04-15T00:00:00Z"),
        ("MSG-010", "payments.state", 0, 5, "acct-3", '{"bal":900}', json.dumps({"v": 1}), 0, None, None, None, "published", "2026-06-04T00:00:00Z"),
        # inventory.updates p0
        ("MSG-011", "inventory.updates", 0, 0, "sku-A", '{"qty":10}', json.dumps({}), 0, "PROD-A", 2, 0, "published", "2026-06-02T00:00:00Z"),
        ("MSG-012", "inventory.updates", 0, 1, "sku-A", '{"qty":14}', json.dumps({}), 0, "PROD-A", 2, 1, "published", "2026-06-02T00:01:00Z"),
    ]
    conn.executemany(
        """INSERT INTO messages (
            msg_id, topic, partition_id, offset, msg_key, payload, headers_json,
            is_tombstone, producer_id, producer_epoch, seq_no, status, created_at_utc
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        messages,
    )

    retries = [
        ("RTY-SEED-1", "MSG-002", "orders.events", 0, 1, "2026-06-04T23:59:00Z", "pending", None),
        ("RTY-SEED-2", "MSG-001", "orders.events", 0, 1, "2026-06-05T08:00:00+08:00", "pending", None),
        ("RTY-SEED-3", "MSG-004", "orders.events", 1, 2, "2026-06-06T00:00:00Z", "pending", None),
    ]
    conn.executemany(
        """INSERT INTO delayed_retries (
            retry_id, msg_id, topic, partition_id, attempt, visible_at_utc, status, dispatched_at_utc
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        retries,
    )

    producers = [
        ("PROD-A", 2, 1, "2026-06-02T00:01:00Z"),
        ("PROD-B", 1, -1, "2026-06-02T00:00:00Z"),
        ("PROD-C", 3, -1, "2026-06-02T00:00:00Z"),
    ]
    conn.executemany(
        "INSERT INTO producers (producer_id, epoch, last_seq, updated_at_utc) VALUES (?, ?, ?, ?)",
        producers,
    )

    dlq_entries = [
        ("DLQ-001", "MSG-003", "orders.events", 0, "ord-102", '{"state":"failed"}', json.dumps({"x-trace": "tr-103", "x-tenant": "t-alpha"}), "SCHEMA_ERR", "missing field sku", "quarantined", 0, "2026-06-01T10:05:00Z", None),
        ("DLQ-002", "MSG-002", "orders.events", 0, "ord-101", '{"state":"paid"}', json.dumps({"x-trace": "tr-102"}), "TIMEOUT", "downstream 504", "quarantined", 0, "2026-06-01T10:10:00Z", None),
        ("DLQ-003", "MSG-007", "payments.state", 0, "acct-2", '{"bal":50}', json.dumps({"x-trace": "tr-201"}), "TIMEOUT", "ledger lock timeout", "quarantined", 0, "2026-06-01T10:15:00Z", None),
    ]
    conn.executemany(
        """INSERT INTO dlq_entries (
            dlq_id, msg_id, topic, partition_id, msg_key, payload, headers_json,
            error_code, error_detail, status, replay_count, quarantined_at_utc, replayed_at_utc
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        dlq_entries,
    )
    conn.commit()
