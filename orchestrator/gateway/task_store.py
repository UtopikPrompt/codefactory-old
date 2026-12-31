"""Gateway-owned SQLite v10 task state.

The database is an application-owned API contract. Version 3 databases gain
durable Ready reconciliation state, legacy gate records are marked unverified,
Ready revocations gain durable cancellation requests, and unauthenticated
feedback and shadow module-registry records are reduced to audited references.
"""

import hashlib
import json
import os
import re
import secrets
import sqlite3
import threading
import time

SCHEMA_VERSION = 10
WEBHOOK_LEASE_SECONDS = 90


def validate_task_id(task_id):
    if not isinstance(task_id, str) or not re.fullmatch(r"[0-9a-f]{32}", task_id):
        raise ValueError("invalid-task-id")
    return task_id


def _create_schema(db):
    db.execute("""CREATE TABLE tasks (
        task_id TEXT PRIMARY KEY,
        repo TEXT NOT NULL,
        issue INTEGER,
        status TEXT NOT NULL CHECK(status IN ('queued','running','completed','failed')),
        payload TEXT NOT NULL,
        result TEXT,
        job TEXT,
        role TEXT NOT NULL CHECK(role IN ('coder','doc')),
        attempts INTEGER NOT NULL DEFAULT 0,
        claim_owner TEXT,
        claimed_at REAL,
        retry_of TEXT,
        retry_key TEXT,
        config_version TEXT NOT NULL,
        config_hash TEXT NOT NULL,
        plan TEXT,
        retry_feedback TEXT,
        pr_url TEXT,
        judge_review TEXT,
        worker_endpoint_index INTEGER,
        signing_envelope TEXT,
        signing_envelope_hash TEXT,
        signing_jti TEXT,
        capability_expires_at INTEGER,
        job_ack TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    )""")
    db.execute("CREATE UNIQUE INDEX task_retry_parent_v2 ON tasks(retry_of) WHERE retry_of IS NOT NULL")
    db.execute("CREATE UNIQUE INDEX task_issue_once_v2 ON tasks(repo,issue) WHERE retry_of IS NULL")
    db.execute("""CREATE TABLE task_events (
        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
        task_id TEXT NOT NULL,
        created_at REAL NOT NULL,
        attempt INTEGER NOT NULL,
        actor TEXT NOT NULL,
        action TEXT NOT NULL,
        outcome TEXT NOT NULL,
        reason TEXT,
        validation_status TEXT,
        score REAL,
        review_topics TEXT NOT NULL DEFAULT '[]',
        failure_details TEXT
    )""")
    db.execute("CREATE INDEX task_events_by_task_v2 ON task_events(task_id,event_id)")
    db.execute("""CREATE TABLE agent_config_versions (
        config_hash TEXT PRIMARY KEY,
        config_version TEXT NOT NULL UNIQUE,
        revision INTEGER NOT NULL UNIQUE,
        catalog TEXT NOT NULL,
        catalog_schema TEXT NOT NULL,
        runtime_config TEXT NOT NULL,
        created_at REAL NOT NULL,
        created_by TEXT NOT NULL
    )""")
    db.execute("""CREATE TABLE agent_config_state (
        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
        active_config_hash TEXT NOT NULL
    )""")
    db.execute("""CREATE TABLE worker_endpoint_state (
        singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
        next_index INTEGER NOT NULL
    )""")
    db.execute("INSERT INTO worker_endpoint_state(singleton,next_index) VALUES(1,0)")
    db.execute("""CREATE TABLE issue_records (
        event_id TEXT PRIMARY KEY,
        task_id TEXT,
        repo TEXT NOT NULL,
        issue INTEGER NOT NULL,
        snapshot_digest TEXT NOT NULL,
        snapshot_json TEXT NOT NULL,
        ready_state TEXT,
        ready_at TEXT,
        ready_actor TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    )""")
    db.execute("CREATE INDEX issue_records_by_task_v3 ON issue_records(task_id)")
    db.execute("""CREATE TABLE gate_verdicts (
        verdict_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        gate TEXT NOT NULL CHECK(gate IN ('preflight','quality')),
        verdict TEXT NOT NULL CHECK(verdict IN ('ACCEPT','PASS','REVISE','BLOCK')),
        revision_digest TEXT NOT NULL,
        patch_digest TEXT,
        evaluator TEXT NOT NULL,
        policy_version TEXT NOT NULL,
        contract_version INTEGER NOT NULL DEFAULT 1,
        rationale TEXT NOT NULL,
        findings_json TEXT NOT NULL,
        evidence_json TEXT NOT NULL,
        plan_set_revision_id TEXT,
        source_revision_id TEXT,
        created_at REAL NOT NULL
    )""")
    db.execute("CREATE INDEX gate_verdicts_by_task_v3 ON gate_verdicts(task_id,gate,created_at)")
    db.execute("""CREATE TABLE audit_ledger (
        audit_id TEXT PRIMARY KEY,
        task_id TEXT,
        actor TEXT NOT NULL,
        action TEXT NOT NULL,
        object_type TEXT NOT NULL,
        object_id TEXT NOT NULL,
        digest TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at REAL NOT NULL
    )""")
    db.execute("CREATE INDEX audit_ledger_by_task_v3 ON audit_ledger(task_id,created_at)")
    _create_ready_reconciliation_schema(db)
    _create_cancellation_schema(db)
    _create_webhook_schema(db)
    _create_task_versioning_schema(db)
    db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")


def _create_task_versioning_schema(db):
    db.execute("""CREATE TABLE task_source_revisions (
        source_revision_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE RESTRICT,
        revision INTEGER NOT NULL CHECK(revision > 0),
        issue_record_event_id TEXT NOT NULL REFERENCES issue_records(event_id) ON DELETE RESTRICT,
        snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest) = 71),
        created_at REAL NOT NULL,
        UNIQUE(task_id,revision)
    )""")
    db.execute("""CREATE TABLE task_source_state (
        task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE RESTRICT,
        current_revision_id TEXT NOT NULL REFERENCES task_source_revisions(source_revision_id)
            ON DELETE RESTRICT
    )""")
    db.execute("""CREATE TABLE task_plan_entries (
        entry_revision_id TEXT PRIMARY KEY,
        entry_id TEXT NOT NULL,
        task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE RESTRICT,
        revision INTEGER NOT NULL CHECK(revision > 0),
        content TEXT NOT NULL,
        content_digest TEXT NOT NULL CHECK(length(content_digest) = 71),
        source_revision_id TEXT REFERENCES task_source_revisions(source_revision_id)
            ON DELETE RESTRICT,
        created_at REAL NOT NULL,
        UNIQUE(entry_id,revision)
    )""")
    db.execute("CREATE INDEX task_plan_entries_by_task ON task_plan_entries(task_id,revision)")
    db.execute("""CREATE TABLE plan_set_revisions (
        plan_set_revision_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(task_id) ON DELETE RESTRICT,
        revision INTEGER NOT NULL CHECK(revision > 0),
        fingerprint TEXT NOT NULL CHECK(length(fingerprint) = 71),
        entries_json TEXT NOT NULL,
        created_at REAL NOT NULL,
        UNIQUE(task_id,revision)
    )""")
    db.execute("""CREATE TABLE plan_set_state (
        task_id TEXT PRIMARY KEY REFERENCES tasks(task_id) ON DELETE RESTRICT,
        current_revision_id TEXT NOT NULL REFERENCES plan_set_revisions(plan_set_revision_id)
            ON DELETE RESTRICT
    )""")
    for table in ("task_source_revisions", "task_plan_entries", "plan_set_revisions"):
        db.execute(f"""CREATE TRIGGER {table}_immutable_update
            BEFORE UPDATE ON {table} BEGIN
                SELECT RAISE(ABORT, 'immutable-task-version');
            END""")
        db.execute(f"""CREATE TRIGGER {table}_immutable_delete
            BEFORE DELETE ON {table} BEGIN
                SELECT RAISE(ABORT, 'immutable-task-version');
            END""")


def root_task_id(db, task_id):
    seen = set()
    current = task_id
    while current:
        if current in seen:
            raise RuntimeError("task-retry-lineage-cycle")
        seen.add(current)
        row = db.execute(
            "SELECT retry_of FROM tasks WHERE task_id=?", (current,)
        ).fetchone()
        if row is None:
            raise ValueError("task-not-found")
        if not row["retry_of"]:
            return current
        current = row["retry_of"]
    raise RuntimeError("task-retry-lineage-invalid")


def current_source_revision(db, task_id):
    root_id = root_task_id(db, task_id)
    return db.execute("""SELECT revision.source_revision_id,revision.task_id,
            revision.revision,revision.issue_record_event_id,revision.snapshot_digest
        FROM task_source_state AS state
        JOIN task_source_revisions AS revision
          ON revision.source_revision_id=state.current_revision_id
        WHERE state.task_id=?""", (root_id,)).fetchone()


def ensure_task_source_revision(db, task_id, issue_record_event_id, now=None):
    """Advance the root task pointer only when referenced current snapshot evidence changes."""
    root_id = root_task_id(db, task_id)
    evidence = db.execute(
        "SELECT snapshot_digest FROM issue_records WHERE event_id=?",
        (issue_record_event_id,),
    ).fetchone()
    if evidence is None:
        raise ValueError("task-source-evidence-unavailable")
    current = current_source_revision(db, root_id)
    if current and current["snapshot_digest"] == evidence["snapshot_digest"]:
        return current["source_revision_id"]
    revision = db.execute(
        "SELECT COALESCE(MAX(revision),0)+1 FROM task_source_revisions WHERE task_id=?",
        (root_id,),
    ).fetchone()[0]
    identity = "|".join((
        root_id, str(revision), issue_record_event_id, evidence["snapshot_digest"],
    ))
    source_revision_id = "src-" + hashlib.sha256(identity.encode()).hexdigest()
    db.execute("""INSERT INTO task_source_revisions(
        source_revision_id,task_id,revision,issue_record_event_id,snapshot_digest,created_at
    ) VALUES(?,?,?,?,?,?)""", (
        source_revision_id, root_id, revision, issue_record_event_id,
        evidence["snapshot_digest"], now if now is not None else time.time(),
    ))
    db.execute("""INSERT INTO task_source_state(task_id,current_revision_id) VALUES(?,?)
        ON CONFLICT(task_id) DO UPDATE SET current_revision_id=excluded.current_revision_id""",
               (root_id, source_revision_id))
    return source_revision_id


def canonical_plan_set(entries):
    """Return the canonical ordered-set JSON and its fingerprint."""
    if not isinstance(entries, list) or not entries:
        raise ValueError("invalid-plan-set")
    canonical_entries = []
    for entry in entries:
        if (not isinstance(entry, dict)
                or set(entry) != {"entry_id", "content_digest", "source_revision_id"}
                or not isinstance(entry["entry_id"], str) or not entry["entry_id"]
                or not isinstance(entry["content_digest"], str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", entry["content_digest"])
                or (entry["source_revision_id"] is not None
                    and not isinstance(entry["source_revision_id"], str))):
            raise ValueError("invalid-plan-set-entry")
        canonical_entries.append({
            "entry_id": entry["entry_id"],
            "content_digest": entry["content_digest"],
            "source_revision_id": entry["source_revision_id"],
        })
    encoded = json.dumps(canonical_entries, sort_keys=True, separators=(",", ":"))
    return encoded, "sha256:" + hashlib.sha256(encoded.encode()).hexdigest()


def record_task_plan(db, task_id, content, now=None):
    """Record an immutable plan entry and its next ordered aggregate revision."""
    if not isinstance(content, str) or not content.strip() or len(content) > 8000:
        raise ValueError("invalid-plan")
    source = current_source_revision(db, task_id)
    source_id = source["source_revision_id"] if source else None
    entry_id = "task-plan:" + task_id
    content_digest = "sha256:" + hashlib.sha256(content.encode()).hexdigest()
    previous = db.execute("""SELECT * FROM task_plan_entries
        WHERE entry_id=? ORDER BY revision DESC LIMIT 1""", (entry_id,)).fetchone()
    if (previous and previous["content"] == content
            and previous["source_revision_id"] == source_id):
        current_set = db.execute("""SELECT revision.* FROM plan_set_state AS state
            JOIN plan_set_revisions AS revision
              ON revision.plan_set_revision_id=state.current_revision_id
            WHERE state.task_id=?""", (task_id,)).fetchone()
        if current_set and _plan_set_current(db, task_id, current_set):
            return dict(current_set)

    entry_revision = (previous["revision"] + 1) if previous else 1
    entry_revision_id = "pe-" + hashlib.sha256(
        f"{entry_id}|{entry_revision}|{content_digest}|{source_id or ''}".encode()
    ).hexdigest()
    db.execute("""INSERT INTO task_plan_entries(
        entry_revision_id,entry_id,task_id,revision,content,content_digest,
        source_revision_id,created_at
    ) VALUES(?,?,?,?,?,?,?,?)""", (
        entry_revision_id, entry_id, task_id, entry_revision, content,
        content_digest, source_id, now if now is not None else time.time(),
    ))
    entries_json, fingerprint = canonical_plan_set([{
        "entry_id": entry_id,
        "content_digest": content_digest,
        "source_revision_id": source_id,
    }])
    set_revision = db.execute(
        "SELECT COALESCE(MAX(revision),0)+1 FROM plan_set_revisions WHERE task_id=?",
        (task_id,),
    ).fetchone()[0]
    revision_id = "ps-" + hashlib.sha256(
        f"{task_id}|{set_revision}|{fingerprint}".encode()
    ).hexdigest()
    db.execute("""INSERT INTO plan_set_revisions(
        plan_set_revision_id,task_id,revision,fingerprint,entries_json,created_at
    ) VALUES(?,?,?,?,?,?)""", (
        revision_id, task_id, set_revision, fingerprint, entries_json,
        now if now is not None else time.time(),
    ))
    db.execute("""INSERT INTO plan_set_state(task_id,current_revision_id) VALUES(?,?)
        ON CONFLICT(task_id) DO UPDATE SET current_revision_id=excluded.current_revision_id""",
               (task_id, revision_id))
    return dict(db.execute(
        "SELECT * FROM plan_set_revisions WHERE plan_set_revision_id=?", (revision_id,)
    ).fetchone())


def _plan_set_current(db, task_id, plan_set):
    source = current_source_revision(db, task_id)
    current_source_id = source["source_revision_id"] if source else None
    try:
        entries = json.loads(plan_set["entries_json"])
    except (TypeError, ValueError):
        return False
    return bool(entries) and all(
        isinstance(entry, dict) and entry.get("source_revision_id") == current_source_id
        and current_source_id is not None
        for entry in entries
    )


def current_plan_set(db, task_id):
    row = db.execute("""SELECT revision.* FROM plan_set_state AS state
        JOIN plan_set_revisions AS revision
          ON revision.plan_set_revision_id=state.current_revision_id
        WHERE state.task_id=?""", (task_id,)).fetchone()
    if row is None:
        return None
    result = dict(row)
    result["current"] = _plan_set_current(db, task_id, row)
    result["entries"] = json.loads(row["entries_json"])
    return result


def _create_ready_reconciliation_schema(db):
    db.execute("""CREATE TABLE ready_project_items (
        project_item_id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL,
        repo TEXT NOT NULL,
        issue INTEGER NOT NULL CHECK(issue > 0),
        readiness TEXT NOT NULL CHECK(readiness IN ('ready','not-ready','removed')),
        snapshot_digest TEXT NOT NULL,
        snapshot_json TEXT NOT NULL,
        poll_generation INTEGER NOT NULL CHECK(poll_generation > 0),
        task_id TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    )""")
    db.execute("CREATE INDEX ready_project_items_by_issue ON ready_project_items(lower(repo),issue)")
    db.execute("CREATE INDEX ready_project_items_by_project_generation ON ready_project_items(project_id,poll_generation)")
    db.execute("""CREATE TABLE ready_project_polls (
        project_id TEXT PRIMARY KEY,
        generation INTEGER NOT NULL CHECK(generation > 0)
    )""")


def _create_cancellation_schema(db):
    db.execute("""CREATE TABLE cancellation_requests (
        task_id TEXT NOT NULL,
        attempt INTEGER NOT NULL CHECK(attempt > 0),
        job_name TEXT,
        reason TEXT NOT NULL CHECK(reason = 'ready-revoked'),
        status TEXT NOT NULL CHECK(status IN ('pending','completed')),
        outcome TEXT,
        last_error TEXT,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        PRIMARY KEY(task_id,attempt)
    )""")
    db.execute("CREATE INDEX cancellation_requests_pending ON cancellation_requests(status,updated_at)")


def _create_webhook_schema_v8(db):
    db.execute("""CREATE TABLE IF NOT EXISTS github_webhook_deliveries (
        delivery_id TEXT PRIMARY KEY,
        event TEXT NOT NULL CHECK(event = 'projects_v2_item'),
        payload_digest TEXT NOT NULL CHECK(length(payload_digest) = 64),
        status TEXT NOT NULL CHECK(status IN ('processing','completed','failed')),
        received_at REAL NOT NULL,
        completed_at REAL
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS github_webhook_delivery_conflicts (
        delivery_id TEXT NOT NULL,
        accepted_digest TEXT NOT NULL CHECK(length(accepted_digest) = 64),
        observed_digest TEXT NOT NULL CHECK(length(observed_digest) = 64),
        observed_event TEXT NOT NULL,
        received_at REAL NOT NULL,
        PRIMARY KEY(delivery_id,observed_digest,observed_event)
    )""")


def _create_webhook_schema(db):
    _create_webhook_schema_v8(db)
    db.execute(
        "ALTER TABLE github_webhook_deliveries ADD COLUMN claim_token TEXT")
    db.execute(
        "ALTER TABLE github_webhook_deliveries "
        "ADD COLUMN lease_expires_at REAL NOT NULL DEFAULT 0")


def _validate_webhook_schema(db, version=9):
    expected = {
        "github_webhook_deliveries": (
            (
                ("delivery_id", "TEXT", 0, 1),
                ("event", "TEXT", 1, 0),
                ("payload_digest", "TEXT", 1, 0),
                ("status", "TEXT", 1, 0),
                ("received_at", "REAL", 1, 0),
                ("completed_at", "REAL", 0, 0),
            ),
            (
                "check(event = 'projects_v2_item')",
                "check(length(payload_digest) = 64)",
                "check(status in ('processing','completed','failed'))",
            ),
        ),
        "github_webhook_delivery_conflicts": (
            (
                ("delivery_id", "TEXT", 1, 1),
                ("accepted_digest", "TEXT", 1, 0),
                ("observed_digest", "TEXT", 1, 2),
                ("observed_event", "TEXT", 1, 3),
                ("received_at", "REAL", 1, 0),
            ),
            (
                "check(length(accepted_digest) = 64)",
                "check(length(observed_digest) = 64)",
            ),
        ),
    }
    if version >= 9:
        delivery_columns, delivery_checks = expected["github_webhook_deliveries"]
        expected["github_webhook_deliveries"] = (
            delivery_columns + (
                ("claim_token", "TEXT", 0, 0),
                ("lease_expires_at", "REAL", 1, 0),
            ),
            delivery_checks,
        )
    for table, (expected_columns, expected_checks) in expected.items():
        columns = tuple(
            (row["name"], row["type"].upper(), row["notnull"], row["pk"])
            for row in db.execute(f"PRAGMA table_info({table})")
        )
        schema = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        normalized_sql = " ".join(schema["sql"].lower().split()) if schema else ""
        if columns != expected_columns or any(
                check not in normalized_sql for check in expected_checks):
            raise sqlite3.DatabaseError("invalid-github-webhook-schema")


def claim_webhook_delivery(
        db, delivery_id, event, payload_digest, now=None, claim_token=None):
    """Durably claim a delivery without storing its raw request body."""
    if (not isinstance(delivery_id, str)
            or not re.fullmatch(
                r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
                delivery_id)
            or event != "projects_v2_item"
            or not isinstance(payload_digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", payload_digest)):
        raise ValueError("invalid-webhook-delivery")
    now = now if now is not None else time.time()
    if claim_token is None:
        claim_token = secrets.token_hex(32)
    if not isinstance(claim_token, str) or not re.fullmatch(r"[0-9a-f]{64}", claim_token):
        raise ValueError("invalid-webhook-claim-token")
    lease_expires_at = now + WEBHOOK_LEASE_SECONDS
    db.execute("BEGIN IMMEDIATE")
    try:
        existing = db.execute(
            "SELECT event,payload_digest,status,lease_expires_at "
            "FROM github_webhook_deliveries WHERE delivery_id=?",
            (delivery_id,),
        ).fetchone()
        if existing:
            if existing["event"] == event and existing["payload_digest"] == payload_digest:
                if existing["status"] == "completed":
                    db.commit()
                    return "duplicate"
                if (existing["status"] == "failed"
                        or existing["lease_expires_at"] <= now):
                    cursor = db.execute("""UPDATE github_webhook_deliveries
                        SET status='processing',received_at=?,completed_at=NULL,
                            claim_token=?,lease_expires_at=?
                        WHERE delivery_id=? AND payload_digest=?
                            AND (status='failed'
                                OR (status='processing' AND lease_expires_at<=?))""",
                                        (now, claim_token, lease_expires_at,
                                         delivery_id, payload_digest, now))
                    db.commit()
                    return "claimed" if cursor.rowcount == 1 else "processing"
                db.commit()
                return "processing"
            db.execute("""INSERT OR IGNORE INTO github_webhook_delivery_conflicts(
                delivery_id,accepted_digest,observed_digest,observed_event,received_at
            ) VALUES(?,?,?,?,?)""", (
                delivery_id, existing["payload_digest"], payload_digest, event, now,
            ))
            db.commit()
            return "conflict"
        db.execute("""INSERT INTO github_webhook_deliveries(
            delivery_id,event,payload_digest,status,received_at,completed_at,
            claim_token,lease_expires_at
        ) VALUES(?,?,?,'processing',?,NULL,?,?)""", (
            delivery_id, event, payload_digest, now, claim_token, lease_expires_at,
        ))
        db.commit()
        return "claimed"
    except Exception:
        db.rollback()
        raise


def renew_webhook_delivery(db, delivery_id, payload_digest, claim_token, now=None):
    """Extend a live claim only while its fencing token still owns the lease."""
    now = now if now is not None else time.time()
    cursor = db.execute("""UPDATE github_webhook_deliveries
        SET lease_expires_at=?
        WHERE delivery_id=? AND payload_digest=? AND status='processing'
            AND claim_token=? AND lease_expires_at>?""",
                        (now + WEBHOOK_LEASE_SECONDS, delivery_id, payload_digest,
                         claim_token, now))
    return cursor.rowcount == 1


def finish_webhook_delivery(
        db, delivery_id, payload_digest, claim_token, status, now=None):
    if status not in ("completed", "failed"):
        raise ValueError("invalid-webhook-delivery-status")
    now = now if now is not None else time.time()
    db.execute("BEGIN IMMEDIATE")
    try:
        cursor = db.execute("""UPDATE github_webhook_deliveries
            SET status=?,completed_at=?,claim_token=NULL,lease_expires_at=0
            WHERE delivery_id=? AND payload_digest=? AND status='processing'
                AND claim_token=? AND lease_expires_at>?""",
                            (status, now, delivery_id, payload_digest, claim_token, now))
        db.commit()
        return cursor.rowcount == 1
    except Exception:
        db.rollback()
        raise


def _migrate_v3_to_v4(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        _create_ready_reconciliation_schema(db)
        db.execute("PRAGMA user_version=4")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v4_to_v5(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        db.execute(
            "ALTER TABLE gate_verdicts ADD COLUMN contract_version INTEGER NOT NULL DEFAULT 0")
        db.execute("PRAGMA user_version=5")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v5_to_v6(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        _create_cancellation_schema(db)
        db.execute("PRAGMA user_version=6")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v6_to_v7(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "feedback_records" in tables:
            for row in db.execute("SELECT * FROM feedback_records").fetchall():
                payload = json.dumps({
                    "provider_event_id": row["provider_event_id"],
                    "kind": row["kind"],
                    "disposition": row["disposition"],
                    "summary_digest": row["summary_digest"],
                    "pr_url": row["pr_url"],
                }, sort_keys=True, separators=(",", ":"))
                audit_id = hashlib.sha256(
                    f"feedback-archive|{row['feedback_id']}".encode()).hexdigest()
                db.execute("""INSERT OR IGNORE INTO audit_ledger(
                    audit_id,task_id,actor,action,object_type,object_id,digest,payload_json,created_at
                ) VALUES(?,?,'issue-or-pr-human','feedback-archived','feedback',?,?,?,?)""", (
                    audit_id, row["task_id"], row["feedback_id"],
                    hashlib.sha256(payload.encode()).hexdigest(), payload, row["created_at"],
                ))
            db.execute("DROP TABLE feedback_records")
        if "module_registry" in tables:
            for row in db.execute("SELECT * FROM module_registry").fetchall():
                payload = json.dumps({
                    "api_version": row["api_version"],
                    "status": row["status"],
                    "config_digest": row["config_digest"],
                    "owner": row["owner"],
                    "updated_at": row["updated_at"],
                }, sort_keys=True, separators=(",", ":"))
                audit_id = hashlib.sha256(
                    f"module-registry-archive|{row['module_name']}".encode()).hexdigest()
                db.execute("""INSERT OR IGNORE INTO audit_ledger(
                    audit_id,task_id,actor,action,object_type,object_id,digest,payload_json,created_at
                ) VALUES(?,NULL,?,'module-registry-archived','module',?,?,?,?)""", (
                    audit_id, row["owner"], row["module_name"],
                    hashlib.sha256(payload.encode()).hexdigest(), payload, row["created_at"],
                ))
            db.execute("DROP TABLE module_registry")
        db.execute("PRAGMA user_version=7")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v7_to_v8(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        _create_webhook_schema_v8(db)
        delivery_columns = {
            row["name"] for row in db.execute(
                "PRAGMA table_info(github_webhook_deliveries)")
        }
        _validate_webhook_schema(
            db, version=9 if {"claim_token", "lease_expires_at"} <= delivery_columns else 8)
        db.execute("PRAGMA user_version=8")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v8_to_v9(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        delivery_columns = {
            row["name"] for row in db.execute(
                "PRAGMA table_info(github_webhook_deliveries)")
        }
        if not {"claim_token", "lease_expires_at"} <= delivery_columns:
            db.execute(
                "ALTER TABLE github_webhook_deliveries ADD COLUMN claim_token TEXT")
            db.execute(
                "ALTER TABLE github_webhook_deliveries "
                "ADD COLUMN lease_expires_at REAL NOT NULL DEFAULT 0")
        _validate_webhook_schema(db)
        db.execute("PRAGMA user_version=9")
        db.commit()
    except Exception:
        db.rollback()
        raise


def _migrate_v9_to_v10(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        gate_columns = {
            row["name"] for row in db.execute("PRAGMA table_info(gate_verdicts)")
        }
        if "plan_set_revision_id" not in gate_columns:
            db.execute("ALTER TABLE gate_verdicts ADD COLUMN plan_set_revision_id TEXT")
        if "source_revision_id" not in gate_columns:
            db.execute("ALTER TABLE gate_verdicts ADD COLUMN source_revision_id TEXT")
        _create_task_versioning_schema(db)

        # Retain only source snapshots actually present in the v9 evidence store.
        for task in db.execute("SELECT task_id FROM tasks ORDER BY rowid").fetchall():
            evidence = db.execute("""SELECT event_id FROM issue_records
                WHERE task_id=? ORDER BY created_at DESC,event_id DESC LIMIT 1""",
                                  (task["task_id"],)).fetchone()
            if evidence:
                ensure_task_source_revision(db, task["task_id"], evidence["event_id"])
        for task in db.execute(
                "SELECT task_id,plan FROM tasks WHERE plan IS NOT NULL ORDER BY rowid").fetchall():
            if current_source_revision(db, task["task_id"]):
                record_task_plan(db, task["task_id"], task["plan"])

        # v9 preflight gates lacked source-bound ordered-set identity and cannot authorize.
        db.execute("UPDATE gate_verdicts SET contract_version=0 WHERE gate='preflight'")
        db.execute("PRAGMA user_version=10")
        db.commit()
    except Exception:
        db.rollback()
        raise


def connect_task_database(path=None, init_lock=None):
    path = path or os.environ.get("TASK_DB_PATH", "/data/tasks/tasks-v3.sqlite3")
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    lock = init_lock or threading.Lock()
    with lock:
        db = sqlite3.connect(path, timeout=30, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=30000")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        if version == 0 and not tables:
            db.execute("BEGIN IMMEDIATE")
            try:
                _create_schema(db)
                db.commit()
                version = SCHEMA_VERSION
            except Exception:
                db.rollback()
                db.close()
                raise
        elif version == 3:
            try:
                _migrate_v3_to_v4(db)
                version = 4
            except Exception:
                db.close()
                raise
        if version == 4:
            try:
                _migrate_v4_to_v5(db)
                version = 5
            except Exception:
                db.close()
                raise
        if version == 5:
            try:
                _migrate_v5_to_v6(db)
                version = 6
            except Exception:
                db.close()
                raise
        if version == 6:
            try:
                _migrate_v6_to_v7(db)
                version = 7
            except Exception:
                db.close()
                raise
        if version == 7:
            try:
                _migrate_v7_to_v8(db)
                version = 8
            except Exception:
                db.close()
                raise
        if version == 8:
            try:
                _migrate_v8_to_v9(db)
                version = 9
            except Exception:
                db.close()
                raise
        if version == 9:
            try:
                _migrate_v9_to_v10(db)
                version = 10
            except Exception:
                db.close()
                raise
        if version != SCHEMA_VERSION:
            db.close()
            raise RuntimeError("unsupported-task-database-version")
        return db
