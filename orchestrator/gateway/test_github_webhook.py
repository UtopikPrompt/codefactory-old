"""Strict GitHub webhook authentication and durable delivery reconciliation."""

import hashlib
import hmac
import io
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from email.message import Message

import pytest

import github_webhook
from server import Handler
from task_api import TaskAPI
from task_store import (
    WEBHOOK_LEASE_SECONDS,
    claim_webhook_delivery,
    connect_task_database,
    finish_webhook_delivery,
    renew_webhook_delivery,
)

SECRET = "a-test-secret-that-is-not-stored"
DELIVERY_ID = "12345678-1234-4abc-8def-1234567890ab"
BODY = b'{"action":"edited","projects_v2_item":{"node_id":"PVTI_123"}}'
TOKEN_A = "a" * 64
TOKEN_B = "b" * 64


def _headers(body=BODY, delivery_id=DELIVERY_ID):
    signature = hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
    return {
        "Content-Length": str(len(body)),
        "Content-Type": "application/json",
        "X-GitHub-Delivery": delivery_id,
        "X-GitHub-Event": "projects_v2_item",
        "X-Hub-Signature-256": f"sha256={signature}",
    }


def _delivery(digest=None, delivery_id=DELIVERY_ID):
    return github_webhook.VerifiedDelivery(
        delivery_id=delivery_id,
        event="projects_v2_item",
        payload_digest=digest or hashlib.sha256(BODY).hexdigest(),
    )


def _create_v8_database(path, *, deliveries=(), malformed_conflicts=False):
    db = sqlite3.connect(path)
    db.execute("""CREATE TABLE github_webhook_deliveries (
        delivery_id TEXT PRIMARY KEY,
        event TEXT NOT NULL CHECK(event = 'projects_v2_item'),
        payload_digest TEXT NOT NULL CHECK(length(payload_digest) = 64),
        status TEXT NOT NULL CHECK(status IN ('processing','completed','failed')),
        received_at REAL NOT NULL,
        completed_at REAL
    )""")
    if malformed_conflicts:
        db.execute("CREATE TABLE github_webhook_delivery_conflicts(delivery_id TEXT)")
    else:
        db.execute("""CREATE TABLE github_webhook_delivery_conflicts (
            delivery_id TEXT NOT NULL,
            accepted_digest TEXT NOT NULL CHECK(length(accepted_digest) = 64),
            observed_digest TEXT NOT NULL CHECK(length(observed_digest) = 64),
            observed_event TEXT NOT NULL,
            received_at REAL NOT NULL,
            PRIMARY KEY(delivery_id,observed_digest,observed_event)
        )""")
    db.executemany(
        "INSERT INTO github_webhook_deliveries VALUES(?,?,?,?,?,?)", deliveries)
    db.execute("PRAGMA user_version=8")
    db.commit()
    db.close()


def test_verify_authenticates_exact_raw_body_and_returns_digest_only():
    headers = _headers()
    verified = github_webhook.verify_request(headers, BODY, SECRET)
    assert verified.delivery_id == DELIVERY_ID
    assert verified.event == "projects_v2_item"
    assert verified.payload_digest == hashlib.sha256(BODY).hexdigest()
    assert set(verified.__dataclass_fields__) == {"delivery_id", "event", "payload_digest"}

    with pytest.raises(github_webhook.InvalidWebhook, match="invalid-webhook-signature"):
        github_webhook.verify_request(headers, BODY + b" ", SECRET)


def test_in_progress_delivery_is_not_acknowledged_as_complete(monkeypatch):
    class HandlerFixture:
        headers = _headers()
        rfile = io.BytesIO(BODY)
        responses = []

        def _transport_allowed(self):
            return True

        def _json(self, status, body):
            self.responses.append((status, body))

        def _task_api(self):
            return self

        def reconcile_github_webhook(self, _delivery):
            return "processing"

    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", SECRET)
    fixture = HandlerFixture()
    fixture.responses = []
    Handler._handle_github_webhook(fixture)
    assert fixture.responses == [(503, {"error": "webhook-delivery-processing"})]


@pytest.mark.parametrize("body", [
    b'{"action":"edited","action":"deleted","projects_v2_item":{"node_id":"PVTI_1"}}',
    b'{"action":"edited","projects_v2_item":{"node_id":"PVTI_1"},"extra":NaN}',
    b'{"action":"edited","projects_v2_item":{"node_id":"PVTI_1"}} trailing',
    b"\xff",
])
def test_verify_rejects_ambiguous_or_invalid_json(body):
    with pytest.raises(github_webhook.InvalidWebhook):
        github_webhook.verify_request(_headers(body), body, SECRET)


def test_read_body_rejects_duplicate_length_and_transfer_encoding():
    headers = Message()
    headers.add_header("Content-Length", str(len(BODY)))
    headers.add_header("Content-Length", str(len(BODY)))
    headers.add_header("Content-Type", "application/json")
    with pytest.raises(github_webhook.InvalidWebhook, match="invalid-webhook-headers"):
        github_webhook.read_body(headers, io.BytesIO(BODY))

    headers = _headers()
    headers["Transfer-Encoding"] = "chunked"
    with pytest.raises(github_webhook.InvalidWebhook, match="invalid-webhook-headers"):
        github_webhook.read_body(headers, io.BytesIO(BODY))


def test_delivery_claim_conflicts_are_digest_only_and_failed_claim_is_retriable(tmp_path):
    db = connect_task_database(str(tmp_path / "deliveries.sqlite3"))
    digest = hashlib.sha256(BODY).hexdigest()
    changed_digest = hashlib.sha256(BODY + b"changed").hexdigest()
    try:
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest, claim_token=TOKEN_A) == "claimed"
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest, claim_token=TOKEN_B) == "processing"
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", changed_digest,
            claim_token=TOKEN_B) == "conflict"
        conflict = db.execute(
            "SELECT accepted_digest,observed_digest FROM github_webhook_delivery_conflicts"
        ).fetchone()
        assert tuple(conflict) == (digest, changed_digest)
        assert "payload" not in {
            row["name"] for row in db.execute("PRAGMA table_info(github_webhook_deliveries)")
        }

        assert finish_webhook_delivery(
            db, DELIVERY_ID, digest, TOKEN_A, "failed")
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest, claim_token=TOKEN_B) == "claimed"
        assert finish_webhook_delivery(
            db, DELIVERY_ID, digest, TOKEN_B, "completed")
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest) == "duplicate"
        assert db.execute(
            "SELECT status FROM github_webhook_deliveries WHERE delivery_id=?", (DELIVERY_ID,)
        ).fetchone()["status"] == "completed"
    finally:
        db.close()


def test_concurrent_claims_process_a_delivery_only_once(tmp_path):
    path = str(tmp_path / "concurrent.sqlite3")
    initialized = connect_task_database(path)
    initialized.close()
    barrier = threading.Barrier(8)

    def claim(index):
        db = connect_task_database(path)
        try:
            barrier.wait(timeout=10)
            return claim_webhook_delivery(
                db, DELIVERY_ID, "projects_v2_item", hashlib.sha256(BODY).hexdigest(),
                claim_token=f"{index + 1:064x}")
        finally:
            db.close()

    with ThreadPoolExecutor(max_workers=8) as executor:
        outcomes = list(executor.map(claim, range(8)))
    assert outcomes.count("claimed") == 1
    assert outcomes.count("processing") == 7


def test_reconciliation_retries_failed_delivery_and_skips_completed_duplicate(tmp_path):
    path = str(tmp_path / "reconciliation.sqlite3")

    class Gateway:
        def _task_db(self):
            return connect_task_database(path)

    api = TaskAPI(None, Gateway())
    calls = []

    def poll():
        calls.append("poll")
        if len(calls) == 1:
            raise RuntimeError("temporary reconciliation failure")
        return {"status": "ok"}

    api.poll_ready_project = poll
    delivery = _delivery()
    with pytest.raises(RuntimeError, match="temporary reconciliation failure"):
        api.reconcile_github_webhook(delivery)
    assert api.reconcile_github_webhook(delivery) == "processed"
    assert api.reconcile_github_webhook(delivery) == "duplicate"
    assert calls == ["poll", "poll"]


def test_v7_database_migrates_to_v9_without_changing_existing_data(tmp_path):
    path = str(tmp_path / "legacy-v7.sqlite3")
    db = connect_task_database(path)
    try:
        db.execute(
            "INSERT INTO tasks(task_id,repo,issue,status,payload,role,config_version,"
            "config_hash,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("a" * 32, "acme/widgets", 17, "queued", "{}", "doc", "1", "hash", 1.0, 1.0),
        )
        db.execute("DROP TABLE github_webhook_delivery_conflicts")
        db.execute("DROP TABLE github_webhook_deliveries")
        db.execute("PRAGMA user_version=7")
    finally:
        db.close()

    migrated = connect_task_database(path)
    try:
        assert migrated.execute("PRAGMA user_version").fetchone()[0] == 10
        task = migrated.execute("SELECT task_id,repo,issue,status,payload FROM tasks").fetchone()
        assert tuple(task) == ("a" * 32, "acme/widgets", 17, "queued", "{}")
        assert migrated.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name='github_webhook_deliveries'"
        ).fetchone() is not None
        assert {
            row["name"] for row in migrated.execute(
                "PRAGMA table_info(github_webhook_deliveries)")
        } >= {"claim_token", "lease_expires_at"}
    finally:
        migrated.close()


def test_v7_migration_rejects_conflicting_webhook_schema_atomically(tmp_path):
    path = str(tmp_path / "conflicting-v7.sqlite3")
    db = connect_task_database(path)
    try:
        db.execute("DROP TABLE github_webhook_delivery_conflicts")
        db.execute("DROP TABLE github_webhook_deliveries")
        db.execute("CREATE TABLE github_webhook_deliveries(delivery_id TEXT PRIMARY KEY)")
        db.execute("PRAGMA user_version=7")
    finally:
        db.close()

    with pytest.raises(sqlite3.DatabaseError, match="invalid-github-webhook-schema"):
        connect_task_database(path)

    unchanged = sqlite3.connect(path)
    try:
        assert unchanged.execute("PRAGMA user_version").fetchone()[0] == 7
        assert unchanged.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name='github_webhook_delivery_conflicts'"
        ).fetchone() is None
        assert unchanged.execute(
            "PRAGMA table_info(github_webhook_deliveries)"
        ).fetchall()[0][1] == "delivery_id"
    finally:
        unchanged.close()


def test_v8_migration_preserves_delivery_rows_and_reclaims_processing_immediately(tmp_path):
    path = str(tmp_path / "legacy-v8.sqlite3")
    digest = hashlib.sha256(BODY).hexdigest()
    rows = [
        (DELIVERY_ID, "projects_v2_item", digest, "processing", 12.5, None),
        ("22345678-1234-4abc-8def-1234567890ab",
         "projects_v2_item", digest, "failed", 13.5, 14.5),
        ("32345678-1234-4abc-8def-1234567890ab",
         "projects_v2_item", digest, "completed", 15.5, 16.5),
    ]
    _create_v8_database(path, deliveries=rows)

    migrated = connect_task_database(path)
    try:
        assert migrated.execute("PRAGMA user_version").fetchone()[0] == 10
        migrated_rows = migrated.execute(
            "SELECT delivery_id,event,payload_digest,status,received_at,completed_at,"
            "claim_token,lease_expires_at FROM github_webhook_deliveries ORDER BY delivery_id"
        ).fetchall()
        for row, original in zip(migrated_rows, sorted(rows)):
            assert tuple(row[:6]) == original
            assert row["claim_token"] is None
            assert row["lease_expires_at"] == 0
        assert "payload" not in {
            row["name"] for row in migrated.execute(
                "PRAGMA table_info(github_webhook_deliveries)")
        }
        assert claim_webhook_delivery(
            migrated, DELIVERY_ID, "projects_v2_item", digest,
            now=20, claim_token=TOKEN_A) == "claimed"
        assert claim_webhook_delivery(
            migrated, rows[1][0], "projects_v2_item", digest,
            now=20, claim_token=TOKEN_B) == "claimed"
        assert claim_webhook_delivery(
            migrated, rows[2][0], "projects_v2_item", digest,
            now=20, claim_token=TOKEN_B) == "duplicate"
    finally:
        migrated.close()


def test_v8_migration_failure_rolls_back_all_schema_changes(tmp_path):
    path = str(tmp_path / "invalid-v8.sqlite3")
    digest = hashlib.sha256(BODY).hexdigest()
    _create_v8_database(
        path,
        deliveries=[(DELIVERY_ID, "projects_v2_item", digest, "processing", 1.0, None)],
        malformed_conflicts=True,
    )

    with pytest.raises(sqlite3.DatabaseError, match="invalid-github-webhook-schema"):
        connect_task_database(path)

    unchanged = sqlite3.connect(path)
    try:
        assert unchanged.execute("PRAGMA user_version").fetchone()[0] == 8
        assert [row[1] for row in unchanged.execute(
            "PRAGMA table_info(github_webhook_deliveries)"
        )] == ["delivery_id", "event", "payload_digest", "status",
               "received_at", "completed_at"]
        assert tuple(unchanged.execute(
            "SELECT delivery_id,event,payload_digest,status,received_at,completed_at "
            "FROM github_webhook_deliveries"
        ).fetchone()) == (DELIVERY_ID, "projects_v2_item", digest, "processing", 1.0, None)
    finally:
        unchanged.close()


def test_claim_survives_reopen_and_only_expired_lease_can_be_reclaimed(tmp_path):
    path = str(tmp_path / "reopened.sqlite3")
    digest = hashlib.sha256(BODY).hexdigest()
    db = connect_task_database(path)
    try:
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest, now=100,
            claim_token=TOKEN_A) == "claimed"
        assert db.execute(
            "SELECT lease_expires_at FROM github_webhook_deliveries WHERE delivery_id=?",
            (DELIVERY_ID,),
        ).fetchone()["lease_expires_at"] == 100 + WEBHOOK_LEASE_SECONDS
    finally:
        db.close()

    reopened = connect_task_database(path)
    try:
        assert claim_webhook_delivery(
            reopened, DELIVERY_ID, "projects_v2_item", digest, now=101,
            claim_token=TOKEN_B) == "processing"
        assert claim_webhook_delivery(
            reopened, DELIVERY_ID, "projects_v2_item", digest,
            now=100 + WEBHOOK_LEASE_SECONDS, claim_token=TOKEN_B) == "claimed"
    finally:
        reopened.close()


def test_stale_token_cannot_renew_or_finish_reclaimed_delivery(tmp_path):
    db = connect_task_database(str(tmp_path / "fenced.sqlite3"))
    digest = hashlib.sha256(BODY).hexdigest()
    try:
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest, now=100,
            claim_token=TOKEN_A) == "claimed"
        assert claim_webhook_delivery(
            db, DELIVERY_ID, "projects_v2_item", digest,
            now=190 + WEBHOOK_LEASE_SECONDS, claim_token=TOKEN_B) == "claimed"
        assert not renew_webhook_delivery(
            db, DELIVERY_ID, digest, TOKEN_A, now=281)
        assert not finish_webhook_delivery(
            db, DELIVERY_ID, digest, TOKEN_A, "completed", now=281)
        assert finish_webhook_delivery(
            db, DELIVERY_ID, digest, TOKEN_B, "completed", now=281)
        assert db.execute(
            "SELECT status FROM github_webhook_deliveries WHERE delivery_id=?",
            (DELIVERY_ID,),
        ).fetchone()["status"] == "completed"
    finally:
        db.close()


def test_slow_reconciliation_heartbeat_keeps_lease_live(monkeypatch, tmp_path):
    path = str(tmp_path / "slow-reconciliation.sqlite3")

    class Gateway:
        def _task_db(self):
            return connect_task_database(path)

    monkeypatch.setattr("task_api.WEBHOOK_HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr("task_store.WEBHOOK_LEASE_SECONDS", 0.06)
    api = TaskAPI(None, Gateway())

    def poll():
        time.sleep(0.15)
        return {"status": "ok"}

    api.poll_ready_project = poll
    assert api.reconcile_github_webhook(_delivery()) == "processed"

    db = connect_task_database(path)
    try:
        row = db.execute(
            "SELECT status,claim_token,lease_expires_at "
            "FROM github_webhook_deliveries WHERE delivery_id=?", (DELIVERY_ID,)
        ).fetchone()
        assert row["status"] == "completed"
        assert row["claim_token"] is None
        assert row["lease_expires_at"] == 0
    finally:
        db.close()


def test_lost_heartbeat_ownership_is_not_reported_as_success(monkeypatch, tmp_path):
    path = str(tmp_path / "lost-heartbeat.sqlite3")

    class Gateway:
        def _task_db(self):
            return connect_task_database(path)

    monkeypatch.setattr("task_api.WEBHOOK_HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr("task_api.renew_webhook_delivery", lambda *_args: False)
    api = TaskAPI(None, Gateway())
    api.poll_ready_project = lambda: time.sleep(0.04)

    assert api.reconcile_github_webhook(_delivery()) == "processing"
    db = connect_task_database(path)
    try:
        row = db.execute(
            "SELECT status,claim_token FROM github_webhook_deliveries WHERE delivery_id=?",
            (DELIVERY_ID,),
        ).fetchone()
        assert row["status"] == "processing"
        assert row["claim_token"] is not None
        assert len(row["claim_token"]) == 64
        assert all(character in "0123456789abcdef" for character in row["claim_token"])
    finally:
        db.close()
