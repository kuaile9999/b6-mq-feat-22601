"""40-test unittest/pytest-compatible grading suite for BrokerStream (b6_mq_feat_22601)."""
import importlib
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest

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


def _load_app():
    root = Path(
        os.environ.get(
            "BROKERSTREAM_TEST_ROOT",
            str(Path(__file__).resolve().parent.parent / "environment"),
        )
    ).resolve()
    root_str = str(root)
    if sys.path[0] != root_str:
        sys.path.insert(0, root_str)
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    importlib.invalidate_caches()
    return (
        importlib.import_module("app.broker_db"),
        importlib.import_module("app.seed_data"),
        importlib.import_module("app.pub_sub"),
        importlib.import_module("app.retry_router"),
        importlib.import_module("app.compaction_log"),
        importlib.import_module("app.producer_fence"),
        importlib.import_module("app.dlq_replay"),
    )


class BrokerStreamTests(unittest.TestCase):
    def setUp(self):
        (
            self.db,
            self.seed,
            self.pub_sub,
            self.retry_router,
            self.compaction_log,
            self.producer_fence,
            self.dlq_replay,
        ) = _load_app()
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmpdir.name) / "broker.db"
        self.conn = self.db.get_connection(self.db_path)
        self.db.init_schema(self.conn)
        self.seed.seed_database(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmpdir.cleanup()

    # ── Legacy v1 pub/sub & seed parity (01–08) ─────────────────────────────
    def test_01_list_topics_v1(self):
        topics = self.pub_sub.list_topics(self.conn)
        self.assertEqual(len(topics), 4)
        self.assertEqual([t["topic"] for t in topics], ["alerts.audit", "inventory.updates", "orders.events", "payments.state"])

    def test_02_partition_watermark_v1(self):
        self.assertEqual(self.pub_sub.get_partition_watermark(self.conn, "orders.events", 0), 3)
        self.assertEqual(self.pub_sub.get_partition_watermark(self.conn, "alerts.audit", 0), 0)

    def test_03_publish_message_preserves_v1_keys(self):
        m = self.pub_sub.publish_message(
            self.conn, "alerts.audit", 0, "k1", '{"ok":true}', headers={"x-app": "test"}
        )
        for key in V1_MESSAGE_KEYS:
            self.assertIn(key, m)
        self.assertEqual(m["offset"], 0)
        self.assertEqual(m["headers"]["x-app"], "test")

    def test_04_consume_partition_ordered_v1(self):
        msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 0, from_offset=0, limit=10)
        self.assertEqual([m["offset"] for m in msgs], [0, 1, 2, 3, 4, 5])

    def test_05_ack_message_v1(self):
        acked = self.pub_sub.ack_message(self.conn, "MSG-001")
        self.assertEqual(acked["status"], "acked")

    def test_06_list_dlq_v1_seed(self):
        entries = self.dlq_replay.list_dlq(self.conn)
        self.assertEqual(len(entries), 3)
        self.assertEqual(entries[0]["headers"]["x-tenant"], "t-alpha")

    def test_07_get_producer_v1_seed(self):
        p = self.producer_fence.get_producer(self.conn, "PROD-A")
        self.assertEqual(p["epoch"], 2)
        self.assertEqual(p["last_seq"], 1)

    def test_08_publish_rejects_unknown_topic_or_partition(self):
        with self.assertRaises(ValueError):
            self.pub_sub.publish_message(self.conn, "no.such.topic", 0, "k", "x")
        with self.assertRaises(ValueError):
            self.pub_sub.publish_message(self.conn, "alerts.audit", 9, "k", "x")

    # ── Feature 1: Delayed & Exponential Retry Topics (09–16) ───────────────
    def test_09_compute_backoff_exponential_and_cap(self):
        self.assertEqual(self.retry_router.compute_backoff_seconds(1, 30, 300), 30)
        self.assertEqual(self.retry_router.compute_backoff_seconds(2, 30, 300), 60)
        self.assertEqual(self.retry_router.compute_backoff_seconds(4, 30, 300), 240)
        self.assertEqual(self.retry_router.compute_backoff_seconds(5, 30, 300), 300)
        with self.assertRaises(ValueError):
            self.retry_router.compute_backoff_seconds(0, 30, 300)
        with self.assertRaises(ValueError):
            self.retry_router.compute_backoff_seconds(True, 30, 300)

    def test_10_normalize_utc_and_add_seconds_rejects_naive(self):
        self.assertEqual(self.db.normalize_utc("2026-06-05T08:00:00+08:00"), "2026-06-05T00:00:00Z")
        self.assertEqual(self.db.normalize_utc("2026-06-04T19:00:00-05:00"), "2026-06-05T00:00:00Z")
        self.assertEqual(self.db.add_seconds_utc("2026-06-05T08:00:00+08:00", 120), "2026-06-05T00:02:00Z")
        with self.assertRaises(ValueError):
            self.db.normalize_utc("2026-06-05T00:00:00")

    def test_11_schedule_retry_uses_utc_visibility(self):
        res = self.retry_router.schedule_retry(
            self.conn, "MSG-001", 2, "2026-06-05T08:00:00+08:00", base_delay_sec=30, max_delay_sec=300
        )
        self.assertEqual(res["action"], "retry")
        self.assertEqual(res["delay_sec"], 60)
        self.assertEqual(res["visible_at_utc"], "2026-06-05T00:01:00Z")

    def test_12_poll_due_retries_respects_exact_utc_boundary(self):
        # RTY-SEED-2 visible at 2026-06-05T08:00:00+08:00 == 2026-06-05T00:00:00Z
        early = self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-04T23:59:59Z")
        self.assertEqual([r["retry_id"] for r in early], ["RTY-SEED-1"])
        exact = self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-04T19:00:00-05:00")
        self.assertEqual([r["retry_id"] for r in exact], ["RTY-SEED-2"])

    def test_13_schedule_retry_escalates_to_dlq_when_exceeding_max_attempts(self):
        res = self.retry_router.schedule_retry(
            self.conn, "MSG-001", 4, "2026-06-05T00:00:00Z", max_attempts=3,
            error_code="EXHAUSTED", error_reason="too many retries"
        )
        self.assertEqual(res["action"], "dlq")
        dlq_rows = self.dlq_replay.list_dlq(self.conn, error_code="EXHAUSTED")
        self.assertEqual(len(dlq_rows), 1)
        self.assertEqual(dlq_rows[0]["headers"]["x-trace"], "tr-101")
        msg = self.conn.execute("SELECT status FROM messages WHERE msg_id='MSG-001'").fetchone()
        self.assertEqual(msg["status"], "dead_lettered")

    def test_14_poll_due_retries_preserves_headers_and_adds_lineage(self):
        dispatched = self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-05T00:00:00Z")
        self.assertEqual(len(dispatched), 2)
        new_id = dispatched[1]["new_msg_id"]
        msgs = self.pub_sub.consume_partition(self.conn, "orders.events", 0, from_offset=0, limit=50)
        delivered = [m for m in msgs if m["msg_id"] == new_id][0]
        self.assertEqual(delivered["headers"]["x-trace"], "tr-101")
        self.assertEqual(delivered["headers"]["x-origin-msg-id"], "MSG-001")
        self.assertEqual(delivered["headers"]["x-retry-attempt"], 1)

    def test_15_poll_due_retries_never_dispatches_twice(self):
        first = self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-05T00:00:00Z")
        second = self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-05T00:00:00Z")
        self.assertEqual(len(first), 2)
        self.assertEqual(second, [])

    def test_16_concurrent_12_thread_poll_due_retries_zero_double_claim(self):
        for i in range(4):
            m = self.pub_sub.publish_message(self.conn, "alerts.audit", 0, f"rk-{i}", f"p-{i}")
            self.retry_router.schedule_retry(
                self.conn, m["msg_id"], 1, "2026-06-05T00:00:00Z", base_delay_sec=10, max_delay_sec=10
            )
        barrier = threading.Barrier(12)
        lock = threading.Lock()
        claimed = []

        def worker():
            tc = self.db.get_connection(self.db_path)
            try:
                barrier.wait()
                got = self.retry_router.poll_due_retries(tc, "alerts.audit", "2026-06-05T00:01:00Z")
                with lock:
                    claimed.extend(got)
            finally:
                tc.close()

        threads = [threading.Thread(target=worker) for _ in range(12)]
        for t in threads: t.start()
        for t in threads: t.join()
        ids = [c["retry_id"] for c in claimed]
        self.assertEqual(len(ids), 4)
        self.assertEqual(len(set(ids)), 4)

    # ── Feature 2: Key-Ordered Tombstone-Safe Log Compaction (17–24) ────────
    def test_17_compaction_keeps_latest_value_per_key_in_order(self):
        res = self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 0, 0, 100)
        # MSG-005 (acct-1 old) & MSG-007 (acct-2 behind tombstone) removed; MSG-006, MSG-008, MSG-009, MSG-010 kept
        self.assertEqual([m["msg_id"] for m in msgs], ["MSG-006", "MSG-008", "MSG-009", "MSG-010"])
        self.assertEqual(res["removed_count"], 2)
        self.assertEqual(res["retained_count"], 4)
        self.assertEqual(res["kept_tombstones"], 1)

    def test_18_compaction_purges_expired_tombstone_without_resurrecting_old_value(self):
        # MSG-007 is acct-2 value (2026-04-03), MSG-008 is acct-2 tombstone (2026-04-10)
        res = self.compaction_log.compact_partition(
            self.conn, "payments.state", 0, tombstone_retention_before_utc="2026-05-01T00:00:00Z"
        )
        msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 0, 0, 100)
        keys = [m["msg_key"] for m in msgs]
        self.assertNotIn("acct-2", keys)
        self.assertEqual(res["purged_tombstones"], 1)
        self.assertEqual(res["kept_tombstones"], 0)
        self.assertEqual([m["msg_id"] for m in msgs], ["MSG-006", "MSG-009", "MSG-010"])

    def test_19_compaction_always_preserves_keyless_records(self):
        self.compaction_log.compact_partition(
            self.conn, "payments.state", 0, tombstone_retention_before_utc="2026-06-01T00:00:00Z"
        )
        msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 0, 0, 100)
        self.assertIn("MSG-009", [m["msg_id"] for m in msgs])

    def test_20_compaction_protects_active_head_window(self):
        # Add another acct-1 update in offset 6 (active head window=2 protects offsets 5 and 6)
        self.pub_sub.publish_message(
            self.conn, "payments.state", 0, "acct-1", '{"bal":999}', created_at_utc="2026-06-04T12:00:00Z"
        )
        self.compaction_log.compact_partition(self.conn, "payments.state", 0, active_head_window=2)
        msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 0, 0, 100)
        acct1 = [m for m in msgs if m["msg_key"] == "acct-1"]
        # offset 1 (eligible latest) and offset 6 (active tail) both kept; offset 0 removed
        self.assertEqual([m["offset"] for m in acct1], [1, 6])

    def test_21_compaction_is_idempotent_on_second_pass(self):
        self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        second = self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        self.assertEqual(second["removed_count"], 0)
        self.assertEqual(second["purged_tombstones"], 0)
        self.assertEqual(second["retained_count"], 4)

    def test_22_compaction_isolates_partitions(self):
        self.pub_sub.publish_message(self.conn, "payments.state", 1, "p1-k", "v1", created_at_utc="2026-04-01T00:00:00Z")
        self.pub_sub.publish_message(self.conn, "payments.state", 1, "p1-k", "v2", created_at_utc="2026-04-02T00:00:00Z")
        self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        p1_msgs = self.pub_sub.consume_partition(self.conn, "payments.state", 1, 0, 100)
        self.assertEqual(len(p1_msgs), 2)

    def test_23_compaction_records_run_audit_and_watermark(self):
        res = self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        self.assertEqual(res["high_watermark"], 6)
        runs = self.conn.execute("SELECT * FROM compaction_runs WHERE topic='payments.state'").fetchall()
        self.assertEqual(len(runs), 1)
        self.assertEqual(runs[0]["high_watermark"], 6)

    def test_24_compaction_handles_empty_partition_and_bad_window(self):
        res = self.compaction_log.compact_partition(self.conn, "alerts.audit", 0)
        self.assertEqual(res["retained_count"], 0)
        self.assertEqual(res["high_watermark"], 0)
        with self.assertRaises(ValueError):
            self.compaction_log.compact_partition(self.conn, "alerts.audit", 0, active_head_window=-1)

    # ── Feature 3: Monotonic Producer Epoch Fencing & Atomic Batches (25–32)
    def test_25_register_producer_bumps_epoch_and_resets_seq(self):
        p1 = self.producer_fence.register_producer(self.conn, "PROD-NEW", "2026-06-05T00:00:00Z")
        self.assertEqual(p1["epoch"], 1)
        self.assertEqual(p1["last_seq"], -1)
        p2 = self.producer_fence.register_producer(self.conn, "PROD-NEW", "2026-06-05T01:00:00Z")
        self.assertEqual(p2["epoch"], 2)
        self.assertEqual(p2["last_seq"], -1)

    def test_26_stale_zombie_producer_epoch_rejected(self):
        # PROD-A is seeded at epoch=2; epoch=1 is a stale zombie
        with self.assertRaises(self.producer_fence.ProducerFencedError):
            self.producer_fence.publish_transactional(
                self.conn, "inventory.updates", 0, "PROD-A", 1, 0, "sku-A", '{"qty":999}', "2026-06-05T00:00:00Z"
            )
        # Future epoch=3 also rejected
        with self.assertRaises(self.producer_fence.ProducerFencedError):
            self.producer_fence.publish_transactional(
                self.conn, "inventory.updates", 0, "PROD-A", 3, 0, "sku-A", '{"qty":999}', "2026-06-05T00:00:00Z"
            )

    def test_27_unregistered_producer_fenced(self):
        with self.assertRaises(self.producer_fence.ProducerFencedError):
            self.producer_fence.publish_transactional(
                self.conn, "alerts.audit", 0, "PROD-GHOST", 1, 0, "k", "v", "2026-06-05T00:00:00Z"
            )

    def test_28_idempotent_duplicate_seq_returns_existing_without_duplicating(self):
        first = self.producer_fence.publish_transactional(
            self.conn, "inventory.updates", 0, "PROD-A", 2, 2, "sku-B", '{"qty":5}', "2026-06-05T00:00:00Z"
        )
        self.assertFalse(first["idempotent_duplicate"])
        dup = self.producer_fence.publish_transactional(
            self.conn, "inventory.updates", 0, "PROD-A", 2, 2, "sku-B", '{"qty":5}', "2026-06-05T00:00:01Z"
        )
        self.assertTrue(dup["idempotent_duplicate"])
        self.assertEqual(dup["msg_id"], first["msg_id"])
        self.assertEqual(self.pub_sub.get_partition_watermark(self.conn, "inventory.updates", 0), 3)

    def test_29_out_of_order_sequence_gap_rejected(self):
        with self.assertRaises(ValueError):
            self.producer_fence.publish_transactional(
                self.conn, "inventory.updates", 0, "PROD-A", 2, 5, "sku-C", '{"qty":1}', "2026-06-05T00:00:00Z"
            )

    def test_30_concurrent_register_producer_yields_strictly_unique_epochs(self):
        barrier = threading.Barrier(8)
        lock = threading.Lock()
        epochs = []

        def worker():
            tc = self.db.get_connection(self.db_path)
            try:
                barrier.wait()
                p = self.producer_fence.register_producer(tc, "PROD-RACE", "2026-06-05T00:00:00Z")
                with lock:
                    epochs.append(p["epoch"])
            finally:
                tc.close()

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(sorted(epochs), list(range(1, 9)))

    def test_31_commit_producer_batch_atomic_success(self):
        records = [
            {"topic": "alerts.audit", "partition_id": 0, "seq_no": 0, "msg_key": "a", "payload": "1"},
            {"topic": "alerts.audit", "partition_id": 0, "seq_no": 1, "msg_key": "b", "payload": "2"},
        ]
        out = self.producer_fence.commit_producer_batch(self.conn, "PROD-B", 1, records, "2026-06-05T00:00:00Z")
        self.assertEqual(len(out), 2)
        self.assertEqual(self.producer_fence.get_producer(self.conn, "PROD-B")["last_seq"], 1)
        self.assertEqual(len(self.pub_sub.consume_partition(self.conn, "alerts.audit", 0)), 2)

    def test_32_commit_producer_batch_mid_failure_rolls_back_all(self):
        records = [
            {"topic": "alerts.audit", "partition_id": 0, "seq_no": 0, "msg_key": "a", "payload": "1"},
            {"topic": "missing.topic", "partition_id": 0, "seq_no": 1, "msg_key": "b", "payload": "2"},
        ]
        with self.assertRaises(ValueError):
            self.producer_fence.commit_producer_batch(self.conn, "PROD-B", 1, records, "2026-06-05T00:00:00Z")
        self.assertEqual(self.producer_fence.get_producer(self.conn, "PROD-B")["last_seq"], -1)
        self.assertEqual(self.pub_sub.consume_partition(self.conn, "alerts.audit", 0), [])

    # ── Feature 4: Selective Idempotent DLQ Replay + E2E (33–40) ────────────
    def test_33_send_to_dlq_preserves_original_headers(self):
        dlq = self.dlq_replay.send_to_dlq(self.conn, "MSG-003", "VAL_ERR", "bad json", "2026-06-05T00:00:00Z")
        self.assertEqual(dlq["headers"]["x-trace"], "tr-103")
        self.assertEqual(dlq["headers"]["x-tenant"], "t-alpha")
        self.assertEqual(dlq["status"], "quarantined")

    def test_34_replay_dlq_filters_by_topic(self):
        res = self.dlq_replay.replay_dlq(self.conn, topic="payments.state", as_of_utc="2026-06-05T00:00:00Z")
        self.assertEqual(res["replayed_dlq_ids"], ["DLQ-003"])
        self.assertEqual(res["count"], 1)
        self.assertEqual(len(self.dlq_replay.list_dlq(self.conn, status="quarantined")), 2)

    def test_35_replay_dlq_filters_by_error_code(self):
        res = self.dlq_replay.replay_dlq(self.conn, error_code="TIMEOUT", as_of_utc="2026-06-05T00:00:00Z")
        self.assertEqual(res["replayed_dlq_ids"], ["DLQ-002", "DLQ-003"])
        self.assertEqual(len(self.dlq_replay.list_dlq(self.conn, error_code="SCHEMA_ERR", status="quarantined")), 1)

    def test_36_replay_dlq_idempotent_replay_key_no_duplicate_publish(self):
        wm_before = self.pub_sub.get_partition_watermark(self.conn, "orders.events", 0)
        r1 = self.dlq_replay.replay_dlq(
            self.conn, topic="orders.events", error_code="SCHEMA_ERR",
            replay_key="REP-2026-001", as_of_utc="2026-06-05T00:00:00Z"
        )
        r2 = self.dlq_replay.replay_dlq(
            self.conn, topic="orders.events", error_code="SCHEMA_ERR",
            replay_key="REP-2026-001", as_of_utc="2026-06-05T00:05:00Z"
        )
        self.assertFalse(r1["idempotent_hit"])
        self.assertTrue(r2["idempotent_hit"])
        self.assertEqual(r2["new_msg_ids"], r1["new_msg_ids"])
        wm_after = self.pub_sub.get_partition_watermark(self.conn, "orders.events", 0)
        self.assertEqual(wm_after, wm_before + 1)

    def test_37_replayed_dlq_entry_never_replayed_twice_without_key(self):
        r1 = self.dlq_replay.replay_dlq(self.conn, topic="orders.events", error_code="SCHEMA_ERR")
        r2 = self.dlq_replay.replay_dlq(self.conn, topic="orders.events", error_code="SCHEMA_ERR")
        self.assertEqual(r1["count"], 1)
        self.assertEqual(r2["count"], 0)

    def test_38_replay_dlq_preserves_original_headers_with_lineage(self):
        r1 = self.dlq_replay.replay_dlq(self.conn, topic="orders.events", error_code="SCHEMA_ERR")
        msgs = self.pub_sub.consume_partition(self.conn, "orders.events", 0, 0, 50)
        rep = [m for m in msgs if m["msg_id"] == r1["new_msg_ids"][0]][0]
        self.assertEqual(rep["headers"]["x-trace"], "tr-103")
        self.assertEqual(rep["headers"]["x-tenant"], "t-alpha")
        self.assertEqual(rep["headers"]["x-dlq-replayed-from"], "DLQ-001")
        self.assertEqual(rep["headers"]["x-dlq-error-code"], "SCHEMA_ERR")
        self.assertEqual(rep["headers"]["x-replay-count"], 1)

    def test_39_v1_pubsub_parity_after_all_four_features(self):
        self.retry_router.poll_due_retries(self.conn, "orders.events", "2026-06-05T00:00:00Z")
        self.compaction_log.compact_partition(self.conn, "payments.state", 0)
        p = self.producer_fence.register_producer(self.conn, "PROD-PARITY", "2026-06-05T00:00:00Z")
        tx_m = self.producer_fence.publish_transactional(
            self.conn, "alerts.audit", 0, "PROD-PARITY", p["epoch"], 0, "pk", "pv", "2026-06-05T00:00:00Z"
        )
        self.dlq_replay.replay_dlq(self.conn, topic="orders.events", error_code="SCHEMA_ERR")
        for key in V1_MESSAGE_KEYS:
            self.assertIn(key, tx_m)
        acked = self.pub_sub.ack_message(self.conn, tx_m["msg_id"])
        self.assertEqual(acked["status"], "acked")

    def test_40_end_to_end_four_feature_coupled_workflow(self):
        # 1. Producer fences old epoch and writes a keyed stream with a tombstone
        p = self.producer_fence.register_producer(self.conn, "PROD-A", "2026-06-05T00:00:00Z")
        self.assertEqual(p["epoch"], 3)
        with self.assertRaises(self.producer_fence.ProducerFencedError):
            self.producer_fence.publish_transactional(
                self.conn, "inventory.updates", 0, "PROD-A", 2, 2, "sku-A", '{"qty":0}', "2026-06-05T00:00:00Z"
            )
        batch = self.producer_fence.commit_producer_batch(
            self.conn, "PROD-A", 3,
            [
                {"topic": "inventory.updates", "partition_id": 0, "seq_no": 0, "msg_key": "sku-Z", "payload": '{"qty":1}', "headers": {"x-src": "e2e"}},
                {"topic": "inventory.updates", "partition_id": 0, "seq_no": 1, "msg_key": "sku-Z", "payload": "", "is_tombstone": True},
            ],
            "2026-06-05T00:00:00Z",
        )
        # 2. Retry escalates past max_attempts into DLQ preserving headers
        esc = self.retry_router.schedule_retry(
            self.conn, batch[0]["msg_id"], 4, "2026-06-05T00:01:00Z", max_attempts=3, error_code="E2E_ERR"
        )
        self.assertEqual(esc["action"], "dlq")
        # 3. Compact inventory.updates purging old tombstone without resurrecting sku-Z qty:1
        comp = self.compaction_log.compact_partition(
            self.conn, "inventory.updates", 0, tombstone_retention_before_utc="2026-06-05T00:00:01Z"
        )
        self.assertEqual(comp["purged_tombstones"], 1)
        inv_msgs = self.pub_sub.consume_partition(self.conn, "inventory.updates", 0, 0, 50)
        self.assertNotIn("sku-Z", [m["msg_key"] for m in inv_msgs])
        # 4. Selectively replay E2E_ERR DLQ entry idempotently
        rep1 = self.dlq_replay.replay_dlq(
            self.conn, topic="inventory.updates", error_code="E2E_ERR", replay_key="E2E-KEY-1", as_of_utc="2026-06-05T00:02:00Z"
        )
        rep2 = self.dlq_replay.replay_dlq(
            self.conn, topic="inventory.updates", error_code="E2E_ERR", replay_key="E2E-KEY-1", as_of_utc="2026-06-05T00:03:00Z"
        )
        self.assertEqual(rep1["count"], 1)
        self.assertTrue(rep2["idempotent_hit"])
        final_msgs = self.pub_sub.consume_partition(self.conn, "inventory.updates", 0, 0, 50)
        replayed = [m for m in final_msgs if m["msg_id"] == rep1["new_msg_ids"][0]][0]
        self.assertEqual(replayed["headers"]["x-src"], "e2e")
        self.assertEqual(replayed["headers"]["x-dlq-error-code"], "E2E_ERR")


if __name__ == "__main__":
    unittest.main()
