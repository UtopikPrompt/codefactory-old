"""Immutable source and ordered plan-set revision coverage."""

import hashlib
import json
import sqlite3
import threading

from task_api import TaskAPI, _quality_gate_accepted
from task_store import (
    canonical_plan_set,
    connect_task_database,
    current_plan_set,
    ensure_task_source_revision,
    record_task_plan,
)
from test_ready_reconciliation import (
    GatewayFixture,
    REPOSITORY_NAME,
    _signed_token,
    _signing_fixture,
    _item,
    _provider,
    _reconciler,
    _rows,
)


def _record_plan(gateway, task_id, content):
    db = gateway._task_db()
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute("UPDATE tasks SET plan=? WHERE task_id=?", (content, task_id))
        revision = record_task_plan(db, task_id, content)
        db.commit()
        return revision
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _accept_preflight(gateway, task_id, digest):
    gateway.handler.path = f"/api/v1/tasks/{task_id}/preflight"
    payload = {
        "verdict": "ACCEPT",
        "revision_digest": digest,
        "evaluator": "fixture-preflight-evaluator",
        "policy_version": "plan-policy-v1",
        "rationale": "The exact ordered plan set is acceptable.",
        "findings": [],
        "evidence": ["plan-set-digest:" + digest],
    }
    api = TaskAPI(gateway.handler, gateway)
    api.gate_verdict(payload)
    return api, payload


def test_v9_migration_preserves_evidence_and_demotes_legacy_preflight(tmp_path):
    path = tmp_path / "legacy-v9.sqlite3"
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE tasks(task_id TEXT PRIMARY KEY,retry_of TEXT,plan TEXT);
        CREATE TABLE issue_records(
            event_id TEXT PRIMARY KEY,task_id TEXT,snapshot_digest TEXT,
            snapshot_json TEXT,created_at REAL
        );
        CREATE TABLE gate_verdicts(
            verdict_id TEXT PRIMARY KEY,task_id TEXT,gate TEXT,verdict TEXT,
            revision_digest TEXT,patch_digest TEXT,evaluator TEXT,policy_version TEXT,
            contract_version INTEGER,rationale TEXT,findings_json TEXT,evidence_json TEXT,
            created_at REAL
        );
        INSERT INTO tasks VALUES('aabbccddeeff00112233445566778899',NULL,'old plan');
        INSERT INTO issue_records VALUES(
            'ready-current','aabbccddeeff00112233445566778899',
            'sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
            '{"title":"current provider snapshot"}',1.0
        );
        INSERT INTO gate_verdicts VALUES(
            'legacy-preflight','aabbccddeeff00112233445566778899','preflight','ACCEPT',
            'sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
            NULL,'old-evaluator','old-policy',1,'old approval','[]','[]',2.0
        );
        PRAGMA user_version=9;
    """)
    db.commit()
    db.close()

    migrated = connect_task_database(str(path))
    try:
        assert migrated.execute("PRAGMA user_version").fetchone()[0] == 10
        assert migrated.execute(
            "SELECT plan FROM tasks WHERE task_id='aabbccddeeff00112233445566778899'"
        ).fetchone()["plan"] == "old plan"
        assert migrated.execute(
            "SELECT snapshot_json FROM issue_records WHERE event_id='ready-current'"
        ).fetchone()["snapshot_json"] == '{"title":"current provider snapshot"}'
        source = migrated.execute(
            "SELECT issue_record_event_id,snapshot_digest FROM task_source_revisions"
        ).fetchone()
        assert source["issue_record_event_id"] == "ready-current"
        assert source["snapshot_digest"].startswith("sha256:")
        assert migrated.execute(
            "SELECT contract_version FROM gate_verdicts WHERE verdict_id='legacy-preflight'"
        ).fetchone()["contract_version"] == 0
        assert migrated.execute("SELECT COUNT(*) FROM task_plan_entries").fetchone()[0] == 1
    finally:
        migrated.close()


def test_ordered_plan_set_digest_binds_entry_order_and_source():
    entries = [
        {"entry_id": "stable-a", "content_digest": "sha256:" + "a" * 64,
         "source_revision_id": "src-" + "1" * 64},
        {"entry_id": "stable-b", "content_digest": "sha256:" + "b" * 64,
         "source_revision_id": "src-" + "2" * 64},
    ]
    encoded, first = canonical_plan_set(entries)
    _, reversed_digest = canonical_plan_set(list(reversed(entries)))
    rebound = [dict(entries[0], source_revision_id="src-" + "3" * 64), entries[1]]
    _, rebound_digest = canonical_plan_set(rebound)

    assert json.loads(encoded) == entries
    assert first != reversed_digest
    assert first != rebound_digest


def test_plan_replay_is_idempotent_conflicts_are_rejected_and_rows_are_immutable(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]

    first = _record_plan(gateway, task_id, "Plan the current issue.")
    replay = _record_plan(gateway, task_id, "Plan the current issue.")
    assert replay["plan_set_revision_id"] == first["plan_set_revision_id"]
    assert len(_rows(gateway, "SELECT * FROM task_plan_entries")) == 1

    api, payload = _accept_preflight(gateway, task_id, first["fingerprint"])
    assert gateway.handler.responses[-1][0] == 202
    api.gate_verdict(payload)
    assert gateway.handler.responses[-1][1]["replayed"] is True
    conflicting = dict(payload, rationale="Conflicting replay.")
    api.gate_verdict(conflicting)
    assert gateway.handler.responses[-1] == (409, {"error": "gate-verdict-conflict"})

    changed = _record_plan(gateway, task_id, "A changed plan entry.")
    assert changed["fingerprint"] != first["fingerprint"]
    assert changed["revision"] == first["revision"] + 1

    db = gateway._task_db()
    try:
        for statement in (
            "UPDATE task_source_revisions SET snapshot_digest=?",
            "DELETE FROM task_source_revisions",
            "UPDATE task_plan_entries SET content=?",
            "DELETE FROM task_plan_entries",
            "UPDATE plan_set_revisions SET fingerprint=?",
            "DELETE FROM plan_set_revisions",
        ):
            try:
                if statement.startswith("UPDATE"):
                    db.execute(statement, ("sha256:" + "f" * 64,))
                else:
                    db.execute(statement)
            except sqlite3.IntegrityError as error:
                assert "immutable-task-version" in str(error)
            else:
                raise AssertionError(f"history mutation unexpectedly succeeded: {statement}")
    finally:
        db.close()


def test_changed_source_and_plan_entry_make_prior_preflight_non_authoritative(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    first = _record_plan(gateway, task_id, "Plan based on the original issue.")
    api, payload = _accept_preflight(gateway, task_id, first["fingerprint"])
    assert gateway.handler.responses[-1][0] == 202

    _reconciler(gateway).poll(_provider([
        _item(title="Edited issue", body="The requested behavior changed."),
    ]))
    _reconciler(gateway).poll(_provider([
        _item(title="Edited issue", body="The requested behavior changed."),
    ]))
    assert len(_rows(gateway, "SELECT * FROM task_source_revisions")) == 2

    db = gateway._task_db()
    try:
        stale = current_plan_set(db, task_id)
        assert stale["current"] is False
    finally:
        db.close()

    gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
    with _signing_fixture(tmp_path) as private_key:
        gateway.handler.headers["Authorization"] = "Bearer " + _signed_token(
            private_key, "supervisor-broker")
        api.reserve({"owner": "supervisor:stale", "max_active_tasks": 1})
    assert gateway.handler.responses[-1] == (204, {})

    replacement = _record_plan(gateway, task_id, "Plan based on the edited issue.")
    assert replacement["fingerprint"] != first["fingerprint"]
    gateway.handler.path = f"/api/v1/tasks/{task_id}/preflight"
    api.gate_verdict(payload)
    assert gateway.handler.responses[-1] == (409, {"error": "gate-revision-mismatch"})
    assert _rows(
        gateway, "SELECT verdict FROM gate_verdicts WHERE gate='preflight'"
    ) == [{"verdict": "ACCEPT"}]


def test_quality_verdict_stales_when_patch_changes(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    patch = "original patch"
    digest = "sha256:" + hashlib.sha256(patch.encode()).hexdigest()
    source = _rows(
        gateway, "SELECT current_revision_id FROM task_source_state WHERE task_id=?",
        (task_id,),
    )[0]["current_revision_id"]
    db = gateway._task_db()
    try:
        task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        db.execute("""UPDATE tasks SET result=?,config_hash=? WHERE task_id=?""", (
            json.dumps({"patch": patch}), task["config_hash"], task_id,
        ))
        db.execute("""INSERT INTO gate_verdicts(
            verdict_id,task_id,gate,verdict,revision_digest,patch_digest,evaluator,
            policy_version,contract_version,rationale,findings_json,evidence_json,
            source_revision_id,created_at
        ) VALUES('quality-current',?,'quality','PASS',?,?,'judge',?,1,'accepted','[]',?,?,1.0)""", (
            task_id, digest, digest, task["config_hash"],
            json.dumps(["worker-validation:passed", "patch-digest:" + digest]),
            source,
        ))
        task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        assert _quality_gate_accepted(db, task) is True
        db.execute("UPDATE tasks SET result=? WHERE task_id=?", (
            json.dumps({"patch": "changed patch"}), task_id,
        ))
        task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        assert _quality_gate_accepted(db, task) is False
    finally:
        db.close()


def test_revision_rollback_and_concurrent_duplicate_source_are_exactly_once(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    initial_count = len(_rows(gateway, "SELECT * FROM task_source_revisions"))
    db = gateway._task_db()
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""INSERT INTO issue_records(
            event_id,task_id,repo,issue,snapshot_digest,snapshot_json,created_at,updated_at
        ) VALUES('rollback-evidence',?,?,?,'sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd','{}',3,3)""",
                   (task_id, REPOSITORY_NAME, 17))
        ensure_task_source_revision(db, task_id, "rollback-evidence")
        db.rollback()
    finally:
        db.close()
    assert len(_rows(gateway, "SELECT * FROM task_source_revisions")) == initial_count

    db = gateway._task_db()
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""INSERT INTO issue_records(
            event_id,task_id,repo,issue,snapshot_digest,snapshot_json,created_at,updated_at
        ) VALUES('concurrent-evidence',?,?,?,'sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee','{}',4,4)""",
                   (task_id, REPOSITORY_NAME, 17))
        db.commit()
    finally:
        db.close()

    barrier = threading.Barrier(2)
    results = []

    def reconcile_same_evidence():
        connection = connect_task_database(gateway.database_path)
        try:
            barrier.wait(timeout=5)
            connection.execute("BEGIN IMMEDIATE")
            result = ensure_task_source_revision(
                connection, task_id, "concurrent-evidence")
            connection.commit()
            results.append(result)
        finally:
            connection.close()

    workers = [threading.Thread(target=reconcile_same_evidence) for _ in range(2)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=10)
        assert not worker.is_alive()

    assert results[0] == results[1]
    assert len(_rows(gateway, "SELECT * FROM task_source_revisions")) == initial_count + 1

