"""Gateway-owned SQLite v3 task state.

The database is an application-owned API contract.  Existing databases are
never adopted or migrated in place: a release using this code must start with
an absent/empty v2 database or fail closed.
"""

import os
import re
import sqlite3
import threading

SCHEMA_VERSION = 3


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
        rationale TEXT NOT NULL,
        findings_json TEXT NOT NULL,
        evidence_json TEXT NOT NULL,
        created_at REAL NOT NULL
    )""")
    db.execute("CREATE INDEX gate_verdicts_by_task_v3 ON gate_verdicts(task_id,gate,created_at)")
    db.execute("""CREATE TABLE feedback_records (
        feedback_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL,
        provider_event_id TEXT NOT NULL,
        kind TEXT NOT NULL CHECK(kind IN ('comment','review','question')),
        disposition TEXT NOT NULL CHECK(disposition IN ('in_scope','out_of_scope','answer_only')),
        summary TEXT NOT NULL,
        summary_digest TEXT NOT NULL,
        pr_url TEXT,
        created_at REAL NOT NULL
    )""")
    db.execute("CREATE UNIQUE INDEX feedback_event_once_v3 ON feedback_records(task_id,provider_event_id)")
    db.execute("""CREATE TABLE module_registry (
        module_name TEXT PRIMARY KEY,
        api_version TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('active','disabled','blocked')),
        config_digest TEXT NOT NULL,
        owner TEXT NOT NULL,
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL
    )""")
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
    db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")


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
            except Exception:
                db.rollback()
                db.close()
                raise
        elif version != SCHEMA_VERSION:
            db.close()
            raise RuntimeError("unsupported-task-database-version")
        return db
