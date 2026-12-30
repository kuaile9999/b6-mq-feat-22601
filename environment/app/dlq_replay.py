"""Baseline stub for Feature 4: Selective idempotent DLQ replay."""
import json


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
    out = []
    for r in conn.execute(sql, params).fetchall():
        d = dict(r)
        d["headers"] = json.loads(d.pop("headers_json") or "{}")
        out.append(d)
    return out


def send_to_dlq(conn, msg_id, error_code, error_detail, as_of_utc):
    raise NotImplementedError("Feature 4: send_to_dlq not implemented in baseline")


def replay_dlq(
    conn,
    topic=None,
    error_code=None,
    limit=50,
    replay_key=None,
    as_of_utc="2026-06-05T00:00:00Z",
):
    raise NotImplementedError("Feature 4: replay_dlq not implemented in baseline")
