"""Fixture-backed Project Ready reconciliation through gateway task persistence."""

import copy
import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import agent_config
import jwt
import task_signing
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from prometheus_client import Counter
from ready_reconciliation import (
    GRAPHQL_URL,
    GitHubGraphQLClient,
    GitHubProjectsProvider,
    ReadyReconciler,
    ReadyReconciliationError,
)
from security import (
    identity,
    reject_credentials,
    validate_assigned_task_id,
    validate_repository,
)
from task_api import TaskAPI
from task_store import SCHEMA_VERSION, connect_task_database

GATEWAY_DIR = Path(__file__).resolve().parent
REPOSITORY = GATEWAY_DIR.parents[1]
PROJECT_ID = "PVT_project_1"
STATUS_FIELD_ID = "PVTSSF_status"
ITEM_ID = "PVTI_item_1"
REPOSITORY_NAME = "acme/widgets"
ISSUE_NUMBER = 17
APP_TOKEN = "fixture-installation-read-token"
ITEM_UPDATED_AT = "2026-01-01T10:00:00Z"
ISSUE_UPDATED_AT = "2026-01-01T09:00:00Z"


class GraphQLFixture:
    """Concrete GraphQL response fixture with the Project schema's connections."""

    def __init__(self, items, page_size=100):
        self.items = list(items)
        self.page_size = page_size
        self.calls = []

    def query(self, document, variables):
        self.calls.append((document, dict(variables)))
        if "ReadyProjectFields" in document:
            connection = {
                "nodes": [{
                    "__typename": "ProjectV2SingleSelectField",
                    "id": STATUS_FIELD_ID,
                    "options": [{"name": "Ready"}, {"name": "In Progress"}],
                }],
                "pageInfo": {"hasNextPage": False, "endCursor": None},
            }
            return {"node": {
                "__typename": "ProjectV2",
                "id": PROJECT_ID,
                "fields": connection,
            }}
        if "ReadyProjectItems" in document:
            page = 0 if variables["cursor"] is None else int(variables["cursor"])
            start = page * self.page_size
            end = start + self.page_size
            return {"node": {
                "__typename": "ProjectV2",
                "id": PROJECT_ID,
                "items": {
                    "nodes": copy.deepcopy(self.items[start:end]),
                    "pageInfo": {
                        "hasNextPage": end < len(self.items),
                        "endCursor": str(page + 1) if end < len(self.items) else None,
                    },
                },
            }}
        raise AssertionError("provider issued an unsupported GraphQL operation")


class GraphQLHTTPResponseFixture:
    def __init__(self, payload):
        self.status = 200
        self.payload = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, limit):
        return self.payload[:limit]


class GraphQLHTTPFixture:
    def __init__(self):
        self.request = None
        self.timeout = None

    def open(self, request, timeout):
        self.request = request
        self.timeout = timeout
        payload = json.loads(request.data)
        if not payload["query"].lstrip().startswith("query"):
            raise AssertionError("read-only GraphQL query required")
        return GraphQLHTTPResponseFixture({"data": {"viewer": {"login": "fixture"}}})


class GitHubAppFixture:
    """Read-only installation-token fixture implementing the gateway App contract."""

    def __init__(self):
        self.write_mints = 0

    def policy(self, repo):
        if repo.lower() != REPOSITORY_NAME:
            raise PermissionError("repository-not-authorized")
        return {"repository": REPOSITORY_NAME}

    def mint(self, repo, write=False):
        self.policy(repo)
        if write:
            self.write_mints += 1
            return {"token": "fixture-installation-write-token"}
        return {"token": APP_TOKEN}


class HandlerFixture:
    def __init__(self):
        self.headers = {}
        self.actions_repo = "acme/scheduler"
        self.path = "/"
        self.responses = []

    def _json(self, status, body):
        self.responses.append((status, body))


class GatewayFixture:
    def __init__(self, database_path):
        self.database_path = str(database_path)
        self.agent_config = agent_config
        self.copy = copy
        self.uuid = uuid
        self.urlsplit = urlsplit
        self.parse_qs = parse_qs
        self.task_signing = task_signing
        self.ACCEPTED_TASKS = Counter(
            "ready_reconciliation_test_" + uuid.uuid4().hex,
            "Fixture-backed Ready task admissions.",
            ["kind"],
        )
        self.app = GitHubAppFixture()
        catalog_files = REPOSITORY / "helm/orchestrator/files"
        catalog = (catalog_files / "agent-catalog.yaml").read_text()
        catalog_schema = (catalog_files / "agent-catalog.schema.json").read_text()
        runtime = json.dumps({
            "version": "1",
            "catalog": catalog,
            "coder_model": "coder-model",
            "judge_model": "judge-model",
            "coder_native_download": False,
            "judge_native_download": False,
            "threshold": 0.8,
            "judge_review_margin": 0.1,
            "max_total_attempts": 8,
            "prompts": {"worker": "", "planner": "", "judge": ""},
        })
        self.configuration = {
            "AGENT_CONFIG_HASH": hashlib.sha256((catalog + catalog_schema + runtime).encode()).hexdigest(),
            "AGENT_CONFIG_VERSION": "1",
            "AGENT_CATALOG_YAML": catalog,
            "AGENT_CATALOG_SCHEMA_JSON": catalog_schema,
            "AGENT_RUNTIME_CONFIG_JSON": runtime,
        }
        self.handler = HandlerFixture()

    def _task_db(self):
        db = connect_task_database(self.database_path)
        try:
            agent_config.initialize(db, self.configuration)
            return db
        except Exception:
            db.close()
            raise

    def _github_app(self):
        return self.app

    @staticmethod
    def _github_project_id():
        return PROJECT_ID

    def _github(self, method, path, body=None, *, token):
        assert method == "GET"
        assert token == APP_TOKEN
        if path == f"/repos/{REPOSITORY_NAME}":
            return {"full_name": REPOSITORY_NAME, "archived": False}
        if path in (
            f"/repos/{REPOSITORY_NAME}/contents",
            f"/repos/{REPOSITORY_NAME}/pulls?per_page=1",
            f"/repos/{REPOSITORY_NAME}/issues?per_page=1",
        ):
            return []
        if path == f"/repos/{REPOSITORY_NAME}/issues/{ISSUE_NUMBER}":
            return {
                "number": ISSUE_NUMBER,
                "html_url": f"https://github.com/{REPOSITORY_NAME}/issues/{ISSUE_NUMBER}",
                "labels": [{"name": "Documentation"}],
            }
        raise AssertionError(f"unexpected GitHub read: {path}")

    def _validate_repository(self, repo, issue, token):
        return validate_repository(repo, issue, token, self._github)

    @staticmethod
    def _reject_credentials(payload, *tokens):
        return reject_credentials(payload, *tokens)

    @staticmethod
    def _identity(payload):
        return identity(payload)

    @staticmethod
    def _validate_assigned_task_id(task_id):
        return validate_assigned_task_id(task_id)


def _item(*, status="Ready", title="Improve the docs", body="Document the API",
          state="OPEN", updated_at=ITEM_UPDATED_AT, issue_updated_at=ISSUE_UPDATED_AT,
          archived=False, item_id=ITEM_ID, issue_number=ISSUE_NUMBER):
    field_values = []
    if status is not None:
        field_values.append({
            "__typename": "ProjectV2ItemFieldSingleSelectValue",
            "name": status,
            "field": {"id": STATUS_FIELD_ID},
        })
    return {
        "id": item_id,
        "updatedAt": updated_at,
        "isArchived": archived,
        "content": {
            "__typename": "Issue",
            "number": issue_number,
            "title": title,
            "body": body,
            "state": state,
            "url": f"https://github.com/{REPOSITORY_NAME}/issues/{issue_number}",
            "updatedAt": issue_updated_at,
            "repository": {"nameWithOwner": REPOSITORY_NAME},
            "labels": {
                "nodes": [{"name": "Documentation"}],
                "pageInfo": {"hasNextPage": False},
            },
        },
        "fieldValues": {
            "nodes": field_values,
            "pageInfo": {"hasNextPage": False, "endCursor": None},
        },
    }


def _provider(items, page_size=100):
    return GitHubProjectsProvider(
        GraphQLFixture(items, page_size), PROJECT_ID, STATUS_FIELD_ID)


def _reconciler(gateway):
    api = TaskAPI(gateway.handler, gateway)
    return ReadyReconciler(gateway._task_db, api.prepare_project_task, api.persist_project_task)


def _rows(gateway, query, parameters=()):
    db = gateway._task_db()
    try:
        return db.execute(query, parameters).fetchall()
    finally:
        db.close()


def test_v5_database_migrates_durable_cancellation_requests(tmp_path):
    path = tmp_path / "legacy-v5.sqlite3"
    db = connect_task_database(str(path))
    try:
        db.execute("DROP TABLE cancellation_requests")
        db.execute("PRAGMA user_version=5")
    finally:
        db.close()

    migrated = connect_task_database(str(path))
    try:
        assert migrated.execute("PRAGMA user_version").fetchone()[0] == 10
        assert migrated.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='cancellation_requests'"
        ).fetchone() is not None
        assert migrated.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='cancellation_requests_pending'"
        ).fetchone() is not None
    finally:
        migrated.close()


def test_interrupted_v4_to_v7_migration_reopens_at_completed_version(tmp_path):
    path = tmp_path / "interrupted-v4.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE gate_verdicts(verdict_id TEXT PRIMARY KEY)")
    connection.execute("CREATE TABLE cancellation_requests(marker TEXT)")
    connection.execute("PRAGMA user_version=4")
    connection.commit()
    connection.close()

    try:
        connect_task_database(str(path))
    except sqlite3.OperationalError:
        pass
    else:
        raise AssertionError("conflicting v5 cancellation table did not interrupt migration")

    failed = sqlite3.connect(path)
    try:
        assert failed.execute("PRAGMA user_version").fetchone()[0] == 5
        assert "contract_version" in {
            row[1] for row in failed.execute("PRAGMA table_info(gate_verdicts)")}
    finally:
        failed.execute("DROP TABLE cancellation_requests")
        failed.commit()
        failed.close()

    recovered = connect_task_database(str(path))
    try:
        assert recovered.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION == 10
        assert recovered.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='cancellation_requests'"
        ).fetchone() is not None
    finally:
        recovered.close()


def test_interrupted_v6_to_v7_migration_keeps_version_six(tmp_path):
    path = tmp_path / "interrupted-v6.sqlite3"
    db = connect_task_database(str(path))
    try:
        db.execute("CREATE TABLE feedback_records(feedback_id TEXT PRIMARY KEY)")
        db.execute("INSERT INTO feedback_records(feedback_id) VALUES('malformed-row')")
        db.execute("PRAGMA user_version=6")
    finally:
        db.close()

    try:
        connect_task_database(str(path))
    except IndexError:
        pass
    else:
        raise AssertionError("malformed v6 archive did not interrupt migration")

    failed = sqlite3.connect(path)
    try:
        assert failed.execute("PRAGMA user_version").fetchone()[0] == 6
        assert failed.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='feedback_records'"
        ).fetchone() is not None
    finally:
        failed.execute("DROP TABLE feedback_records")
        failed.commit()
        failed.close()

    recovered = connect_task_database(str(path))
    try:
        assert recovered.execute("PRAGMA user_version").fetchone()[0] == 10
    finally:
        recovered.close()


def test_v6_shadow_records_migrate_to_redacted_audit(tmp_path):
    path = tmp_path / "legacy-v6.sqlite3"
    db = connect_task_database(str(path))
    task_id = "a" * 32
    summary_digest = "sha256:" + "b" * 64
    try:
        db.execute("""CREATE TABLE feedback_records (
            feedback_id TEXT PRIMARY KEY,task_id TEXT NOT NULL,provider_event_id TEXT NOT NULL,
            kind TEXT NOT NULL,disposition TEXT NOT NULL,summary TEXT NOT NULL,
            summary_digest TEXT NOT NULL,pr_url TEXT,created_at REAL NOT NULL
        )""")
        db.execute("""INSERT INTO feedback_records VALUES(
            'feedback-1',?,'review-1','review','in_scope','private comment text',?,NULL,1.0)""",
                   (task_id, summary_digest))
        db.execute("""CREATE TABLE module_registry (
            module_name TEXT PRIMARY KEY,api_version TEXT NOT NULL,status TEXT NOT NULL,
            config_digest TEXT NOT NULL,owner TEXT NOT NULL,created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        )""")
        db.execute("""INSERT INTO module_registry VALUES(
            'shadow-module','v1','active',?,'operator',1.0,2.0)""",
                   ("sha256:" + "c" * 64,))
        db.execute("PRAGMA user_version=6")
    finally:
        db.close()

    migrated = connect_task_database(str(path))
    try:
        assert migrated.execute("PRAGMA user_version").fetchone()[0] == 10
        assert migrated.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='feedback_records'"
        ).fetchone() is None
        assert migrated.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='module_registry'"
        ).fetchone() is None
        audit = migrated.execute(
            "SELECT payload_json FROM audit_ledger WHERE action='feedback-archived'"
        ).fetchone()
        archived = json.loads(audit["payload_json"])
        assert archived["provider_event_id"] == "review-1"
        assert archived["summary_digest"] == summary_digest
        assert "private comment text" not in audit["payload_json"]
        module_audit = migrated.execute(
            "SELECT payload_json FROM audit_ledger WHERE action='module-registry-archived'"
        ).fetchone()
        assert json.loads(module_audit["payload_json"])["api_version"] == "v1"
    finally:
        migrated.close()


@contextmanager
def _signing_fixture(tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    private_path = tmp_path / "supervisor-private.pem"
    public_path = tmp_path / "supervisor-public.pem"
    private_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption()))
    public_path.write_bytes(key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    previous = os.environ.get("TASK_SIGNING_PUBLIC_KEY_FILE")
    os.environ["TASK_SIGNING_PUBLIC_KEY_FILE"] = str(public_path)
    try:
        yield private_path.read_bytes()
    finally:
        if previous is None:
            os.environ.pop("TASK_SIGNING_PUBLIC_KEY_FILE", None)
        else:
            os.environ["TASK_SIGNING_PUBLIC_KEY_FILE"] = previous


def _signed_token(private_key, purpose, **claims):
    now = int(time.time())
    return jwt.encode({
        "iss": "codefactory-supervisor",
        "aud": "codefactory-gateway",
        "iat": now,
        "exp": now + 900,
        "jti": uuid.uuid4().hex,
        "purpose": purpose,
        **claims,
    }, private_key, algorithm="RS256")


def _fail_task(gateway, task_id):
    db = gateway._task_db()
    try:
        db.execute("UPDATE tasks SET status='failed',result=? WHERE task_id=?",
                   (json.dumps({"status": "failed"}), task_id))
    finally:
        db.close()


def test_ready_project_item_creates_one_durable_task_and_snapshot(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    result = _reconciler(gateway).poll(_provider([_item()]))

    tasks = _rows(gateway, "SELECT task_id,repo,issue,status,role,payload FROM tasks")
    item = _rows(gateway, "SELECT readiness,task_id FROM ready_project_items")
    snapshots = _rows(gateway, "SELECT ready_state,task_id FROM issue_records ORDER BY event_id")
    gates = _rows(gateway, "SELECT gate FROM gate_verdicts")

    assert result["status"] == "reconciled"
    assert result["admitted"] == 1
    assert result["ready"] == 1
    assert len(tasks) == 1
    task_id = tasks[0]["task_id"]
    assert (tasks[0]["repo"], tasks[0]["issue"], tasks[0]["status"], tasks[0]["role"]) == (
        REPOSITORY_NAME, ISSUE_NUMBER, "queued", "doc")
    assert json.loads(tasks[0]["payload"])["ready"] is True
    assert item[0]["readiness"] == "ready"
    assert item[0]["task_id"] == task_id
    assert any(snapshot["ready_state"] == "ready" and snapshot["task_id"] == task_id
               for snapshot in snapshots)
    assert gates == []


def test_duplicate_project_poll_reuses_task_and_retained_snapshot(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    first = _reconciler(gateway).poll(_provider([_item()]))
    second = _reconciler(gateway).poll(_provider([_item()]))

    assert first["admitted"] == 1
    assert second["admitted"] == 0
    assert second["reused"] == 1
    assert len(_rows(gateway, "SELECT task_id FROM tasks")) == 1
    assert len(_rows(gateway, "SELECT event_id FROM issue_records")) == 2
    assert len(_rows(gateway, "SELECT audit_id FROM audit_ledger")) == 2


def test_second_ready_project_item_for_same_issue_reuses_parent_task(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    result = _reconciler(gateway).poll(_provider([
        _item(item_id=ITEM_ID),
        _item(item_id="PVTI_item_2"),
    ], page_size=1))
    tasks = _rows(gateway, "SELECT task_id,repo,issue FROM tasks")
    items = _rows(gateway, "SELECT task_id FROM ready_project_items")

    assert result["admitted"] == 1
    assert result["reused"] == 1
    assert len(tasks) == 1
    assert len(items) == 2
    assert {item["task_id"] for item in items} == {tasks[0]["task_id"]}


def test_non_ready_project_item_is_recorded_without_task_admission(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    result = _reconciler(gateway).poll(_provider([_item(status="In Progress")]))

    state = _rows(gateway, "SELECT readiness,task_id FROM ready_project_items")
    issue = _rows(gateway, "SELECT ready_state,snapshot_json FROM issue_records")
    assert result["not_ready"] == 1
    assert result["admitted"] == 0
    assert state[0]["readiness"] == "not-ready"
    assert state[0]["task_id"] is None
    assert json.loads(issue[0]["snapshot_json"])["ready"] is False
    assert _rows(gateway, "SELECT task_id FROM tasks") == []


def test_project_item_removal_cancels_queued_task_and_retains_tombstone(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    first = _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]

    removed = _reconciler(gateway).poll(_provider([]))
    item = _rows(gateway, "SELECT readiness,task_id FROM ready_project_items")[0]
    task = _rows(gateway, "SELECT status FROM tasks WHERE task_id=?", (task_id,))[0]
    tombstone = _rows(
        gateway,
        "SELECT snapshot_json FROM issue_records WHERE ready_state='removed' AND task_id=?",
        (task_id,),
    )

    assert first["admitted"] == 1
    assert removed["removed"] == 1
    assert item["readiness"] == "removed"
    assert item["task_id"] == task_id
    assert task["status"] == "failed"
    assert _rows(
        gateway,
        "SELECT outcome,reason FROM task_events WHERE task_id=? ORDER BY event_id DESC LIMIT 1",
        (task_id,),
    )[0]["reason"] == "ready-revoked"
    assert json.loads(tombstone[0]["snapshot_json"])["project"]["readiness"] == "removed"


def test_ready_revocation_quiesces_running_job_and_preserves_existing_pr(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    candidate = json.dumps({"status": "candidate", "patch": "validated internal evidence"})
    db = gateway._task_db()
    try:
        db.execute("""UPDATE tasks SET status='running',attempts=1,claim_owner='supervisor:1',
            claimed_at=?,job_ack=?,result=?,pr_url=? WHERE task_id=?""", (
            time.time(), json.dumps({"name": "worker-job-1"}), candidate,
            f"https://github.com/{REPOSITORY_NAME}/pull/42", task_id,
        ))
    finally:
        db.close()

    _reconciler(gateway).poll(_provider([_item(status="In Progress")]))

    task = _rows(
        gateway, "SELECT status,result,pr_url FROM tasks WHERE task_id=?", (task_id,)
    )[0]
    cancellation = _rows(
        gateway, "SELECT * FROM cancellation_requests WHERE task_id=?", (task_id,)
    )[0]
    assert task["status"] == "failed"
    assert task["result"] == candidate
    assert task["pr_url"] == f"https://github.com/{REPOSITORY_NAME}/pull/42"
    assert cancellation["job_name"] == "worker-job-1"
    assert cancellation["reason"] == "ready-revoked"
    assert cancellation["status"] == "pending"
    gateway.handler.path = f"/api/v1/tasks/{task_id}"
    TaskAPI(gateway.handler, gateway).get_task()
    assert gateway.handler.responses[-1][1]["cancellation_requests"][0]["status"] == "pending"
    with _signing_fixture(tmp_path) as private_key:
        gateway.handler.headers["Authorization"] = "Bearer " + _signed_token(
            private_key, "supervisor-broker")
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/publish"
        TaskAPI(gateway.handler, gateway).authorize_publication({
            "owner": "supervisor:1", "attempt": 1,
        })
    assert gateway.handler.responses[-1] == (409, {"error": "task-claim-lost"})
    assert gateway.app.write_mints == 0


def test_revocation_job_ack_race_records_late_job_for_cancellation(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    db = gateway._task_db()
    try:
        db.execute("""UPDATE tasks SET status='running',attempts=1,claim_owner='supervisor:1',
            claimed_at=?,job=?,signing_envelope='sealed-capability' WHERE task_id=?""",
                   (time.time(), json.dumps({"name": "worker-job-race"}), task_id))
    finally:
        db.close()
    _reconciler(gateway).poll(_provider([_item(status="In Progress")]))
    with _signing_fixture(tmp_path) as private_key:
        gateway.handler.headers["Authorization"] = "Bearer " + _signed_token(
            private_key, "supervisor-broker")
        api = TaskAPI(gateway.handler, gateway)
        gateway.handler.path = "/api/v1/supervisor/tasks/joback"
        api.joback({
            "task_id": task_id,
            "owner": "supervisor:1",
            "attempt": 1,
            "job": {"name": "worker-job-race"},
        })
        joback_response = gateway.handler.responses[-1]
        gateway.handler.path = "/api/v1/supervisor/cancellations"
        api.pending_cancellations()
        assert gateway.handler.responses[-1][1]["cancellations"][0]["job_name"] == "worker-job-race"
        result = {
            "task_id": task_id, "attempt": 1, "job_name": "worker-job-race",
            "outcome": "failed", "error": "kubernetes-api-http-403",
        }
        gateway.handler.path = "/api/v1/supervisor/cancellations/result"
        api.record_cancellation_result(result)
        assert _rows(
            gateway, "SELECT status,last_error FROM cancellation_requests WHERE task_id=?", (task_id,)
        )[0]["status"] == "pending"
        result.update(outcome="pending", error="worker-not-quiescent")
        api.record_cancellation_result(result)
        assert _rows(
            gateway, "SELECT status,last_error FROM cancellation_requests WHERE task_id=?", (task_id,)
        )[0]["status"] == "pending"
        result.update(outcome="quiescent", error=None)
        api.record_cancellation_result(result)
        api.record_cancellation_result(result)

    cancellation = _rows(
        gateway, "SELECT * FROM cancellation_requests WHERE task_id=?", (task_id,)
    )[0]
    assert joback_response == (
        202, {"task_id": task_id, "cancellation_pending": True})
    assert cancellation["job_name"] == "worker-job-race"
    assert cancellation["status"] == "completed"
    assert cancellation["outcome"] == "quiescent"


def test_explicit_retry_uses_same_ready_issue_lineage(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    poll = _reconciler(gateway).poll(_provider([_item()]))
    parent_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    _fail_task(gateway, parent_id)

    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{parent_id}/retry"
    TaskAPI(gateway.handler, gateway).retry({
        "retry_key": "retry-1", "poll_generation": poll["poll_generation"]})

    assert gateway.handler.responses[-1][0] == 202
    children = _rows(gateway, "SELECT task_id,retry_of,role FROM tasks WHERE retry_of=?", (parent_id,))
    assert len(children) == 1
    assert children[0]["retry_of"] == parent_id
    assert children[0]["role"] == "doc"


def test_retry_is_rejected_after_ready_removal(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    parent_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    _fail_task(gateway, parent_id)
    removed = _reconciler(gateway).poll(_provider([]))

    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{parent_id}/retry"
    TaskAPI(gateway.handler, gateway).retry({
        "retry_key": "retry-after-removal",
        "poll_generation": removed["poll_generation"],
    })

    assert gateway.handler.responses[-1] == (409, {"error": "issue-not-ready"})
    assert _rows(gateway, "SELECT task_id FROM tasks WHERE retry_of=?", (parent_id,)) == []


def test_retry_stays_blocked_after_reready_until_worker_is_quiescent(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    candidate = json.dumps({"status": "candidate", "patch": "retained candidate"})
    job = json.dumps({"name": "worker-job-revoked"})
    db = gateway._task_db()
    try:
        db.execute("""UPDATE tasks SET status='running',attempts=1,claim_owner='supervisor:1',
            claimed_at=?,job=?,job_ack=?,result=?,signing_envelope='sealed-capability'
            WHERE task_id=?""",
                   (time.time(), job, job, candidate, task_id))
    finally:
        db.close()

    _reconciler(gateway).poll(_provider([_item(status="In Progress")]))
    restored = _reconciler(gateway).poll(_provider([_item()]))
    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.path = f"/api/v1/tasks/{task_id}/retry"
    retry_request = {"retry_key": "retry-after-reready", "poll_generation": restored["poll_generation"]}
    api = TaskAPI(gateway.handler, gateway)
    api.retry(retry_request)
    assert gateway.handler.responses[-1] == (409, {"error": "ready-revocation-pending"})
    assert _rows(gateway, "SELECT task_id FROM tasks WHERE retry_of=?", (task_id,)) == []

    with _signing_fixture(tmp_path) as private_key:
        gateway.handler.headers["Authorization"] = "Bearer " + _signed_token(
            private_key, "supervisor-broker")
        gateway.handler.path = "/api/v1/supervisor/cancellations/result"
        api.record_cancellation_result({
            "task_id": task_id, "attempt": 1, "job_name": "worker-job-revoked",
            "outcome": "pending", "error": "worker-not-quiescent",
        })
        assert _rows(
            gateway, "SELECT status FROM cancellation_requests WHERE task_id=?", (task_id,)
        )[0]["status"] == "pending"
        api.record_cancellation_result({
            "task_id": task_id, "attempt": 1, "job_name": "worker-job-revoked",
            "outcome": "quiescent", "error": None,
        })
        gateway.handler.path = f"/api/v1/tasks/{task_id}"
        api.get_task()
        assert gateway.handler.responses[-1][1]["cancellation_requests"][0]["status"] == "completed"

    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{task_id}/retry"
    api.retry(retry_request)
    assert gateway.handler.responses[-1][0] == 202
    assert len(_rows(gateway, "SELECT task_id FROM tasks WHERE retry_of=?", (task_id,))) == 1


def test_retry_rejects_generation_changed_after_successful_poll(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    initial = _reconciler(gateway).poll(_provider([_item()]))
    parent_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    _fail_task(gateway, parent_id)
    _reconciler(gateway).poll(_provider([_item()]))

    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{parent_id}/retry"
    TaskAPI(gateway.handler, gateway).retry({
        "retry_key": "retry-stale-generation",
        "poll_generation": initial["poll_generation"],
    })

    assert gateway.handler.responses[-1] == (409, {"error": "ready-generation-changed"})
    assert _rows(gateway, "SELECT task_id FROM tasks WHERE retry_of=?", (parent_id,)) == []


def test_retry_rejects_superseded_poll_race(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    _reconciler(gateway).poll(_provider([_item()]))
    parent_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    _fail_task(gateway, parent_id)
    reconciler = _reconciler(gateway)
    stale_generation = reconciler._begin_poll(PROJECT_ID)
    reconciler._begin_poll(PROJECT_ID)
    superseded = reconciler._apply(_provider([_item()]).poll(), stale_generation)

    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{parent_id}/retry"
    TaskAPI(gateway.handler, gateway).retry({
        "retry_key": "retry-superseded-poll",
        "poll_generation": stale_generation,
    })

    assert superseded["status"] == "superseded"
    assert gateway.handler.responses[-1] == (409, {"error": "ready-generation-changed"})
    assert _rows(gateway, "SELECT task_id FROM tasks WHERE retry_of=?", (parent_id,)) == []


def test_preflight_revise_and_block_never_reserve_worker_execution(tmp_path):
    for verdict in ("REVISE", "BLOCK"):
        gateway = GatewayFixture(tmp_path / f"{verdict.lower()}.sqlite3")
        _reconciler(gateway).poll(_provider([_item()]))
        task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
        with _signing_fixture(tmp_path) as private_key:
            gateway.handler.headers["Authorization"] = "Bearer " + _signed_token(
                private_key, "supervisor-broker")
            api = TaskAPI(gateway.handler, gateway)
            gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
            api.reserve({"owner": "supervisor:plan", "max_active_tasks": 1})
            assert gateway.handler.responses[-1][0] == 200
            plan = f"Plan for {verdict.lower()} test."
            gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/transition"
            api.broker_transition({
                "owner": "supervisor:plan",
                "attempt": 1,
                "updates": {"plan": plan},
                "requeue": True,
            })
            assert gateway.handler.responses[-1][0] == 200
            plan_digest = _rows(
                gateway, "SELECT fingerprint FROM plan_set_revisions WHERE task_id=?",
                (task_id,),
            )[-1]["fingerprint"]
            gateway.handler.path = f"/api/v1/tasks/{task_id}/preflight"
            api.gate_verdict({
                "verdict": verdict,
                "revision_digest": plan_digest,
                "evaluator": "fixture-preflight-evaluator",
                "policy_version": "plan-policy-v1",
                "rationale": f"The plan is {verdict.lower()}.",
                "findings": ["revise the plan"] if verdict == "REVISE" else ["blocked"],
                "evidence": ["plan-digest:" + hashlib.sha256(plan.encode()).hexdigest()],
            })
            assert gateway.handler.responses[-1][0] == 202
            gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
            api.reserve({"owner": "supervisor:next", "max_active_tasks": 1})
            assert gateway.handler.responses[-1] == (204, {})
        task = _rows(
            gateway, "SELECT status,job_ack FROM tasks WHERE task_id=?", (task_id,)
        )[0]
        assert task["status"] == "queued"
        assert task["job_ack"] is None


def test_preflight_and_quality_evidence_gate_real_task_progression(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    api = TaskAPI(gateway.handler, gateway)
    with _signing_fixture(tmp_path) as private_key:
        poll = _reconciler(gateway).poll(_provider([_item()]))
        task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
        supervisor_token = _signed_token(private_key, "supervisor-broker")
        gateway.handler.headers["Authorization"] = "Bearer " + supervisor_token

        gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
        api.reserve({"owner": "supervisor:1", "max_active_tasks": 1})
        first_claim = gateway.handler.responses[-1][1]["task"]
        assert gateway.handler.responses[-1][0] == 200
        assert first_claim["task_id"] == task_id
        assert first_claim["attempts"] == 1

        plan = "Implement the requested API change and validate the exact patch."
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/transition"
        api.broker_transition({
            "owner": "supervisor:1",
            "attempt": 1,
            "updates": {"plan": plan},
            "event": {"actor": "supervisor", "action": "plan", "outcome": "recorded"},
            "requeue": True,
        })
        assert gateway.handler.responses[-1][0] == 200

        plan_digest = _rows(
            gateway, "SELECT fingerprint FROM plan_set_revisions WHERE task_id=?",
            (task_id,),
        )[-1]["fingerprint"]
        db = gateway._task_db()
        try:
            db.execute("""INSERT INTO gate_verdicts(
                verdict_id,task_id,gate,verdict,revision_digest,patch_digest,evaluator,
                policy_version,contract_version,rationale,findings_json,evidence_json,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""", (
                "legacy-gate", task_id, "preflight", "ACCEPT", plan_digest, None,
                "legacy-evaluator", "legacy-policy", 0, "old approval", "[]", "[]", 1.0,
            ))
        finally:
            db.close()

        gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
        api.reserve({"owner": "supervisor:2", "max_active_tasks": 1})
        assert gateway.handler.responses[-1] == (204, {})
        assert _rows(gateway, "SELECT status FROM tasks WHERE task_id=?", (task_id,))[0]["status"] == "queued"

        gateway.handler.path = f"/api/v1/tasks/{task_id}/preflight"
        api.gate_verdict({
            "verdict": "ACCEPT",
            "revision_digest": "sha256:" + "c" * 64,
            "evaluator": "fixture-preflight-evaluator",
            "policy_version": "plan-policy-v1",
            "rationale": "A stale plan revision is not accepted.",
            "findings": [],
            "evidence": [],
        })
        assert gateway.handler.responses[-1] == (409, {"error": "gate-revision-mismatch"})

        api.gate_verdict({
            "verdict": "ACCEPT",
            "revision_digest": plan_digest,
            "evaluator": "fixture-preflight-evaluator",
            "policy_version": "plan-policy-v1",
            "rationale": "The exact plan revision is acceptable.",
            "findings": [],
            "evidence": ["plan-digest:" + plan_digest],
        })
        assert gateway.handler.responses[-1][0] == 202

        gateway.handler.path = "/api/v1/supervisor/tasks/reserve"
        api.reserve({"owner": "supervisor:3", "max_active_tasks": 1})
        execution_claim = gateway.handler.responses[-1][1]["task"]
        assert gateway.handler.responses[-1][0] == 200
        assert execution_claim["attempts"] == 2

        task_capability = _signed_token(
            private_key, "task-capability", task_id=task_id, repo=REPOSITORY_NAME,
            issue_number=ISSUE_NUMBER, attempt=2)
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/seal"
        api.seal({
            "task_id": task_id, "owner": "supervisor:3", "attempt": 2,
            "envelope": task_capability,
        })
        assert gateway.handler.responses[-1][0] == 200
        gateway.handler.path = "/api/v1/supervisor/tasks/jobstart"
        job_request = {
            "task_id": task_id, "owner": "supervisor:3", "attempt": 2,
            "job": {"name": "worker-job-2"},
        }
        api.jobstart(job_request)
        assert gateway.handler.responses[-1][0] == 200
        api.jobstart(job_request)
        assert gateway.handler.responses[-1] == (
            200, {"task_id": task_id, "replayed": True})
        api.joback(job_request)
        assert gateway.handler.responses[-1][0] == 200

        candidate = {
            "task_id": task_id,
            "repo": REPOSITORY_NAME,
            "issue_number": ISSUE_NUMBER,
            "status": "candidate",
            "validation": {"status": "passed"},
            "patch": "verified candidate patch",
            "attempt": 2,
        }
        gateway.handler.path = f"/api/v1/tasks/{task_id}"
        gateway.handler.headers["Authorization"] = "Bearer " + task_capability
        api.result(candidate)
        assert gateway.handler.responses[-1][0] == 200

        gateway.handler.headers["Authorization"] = "Bearer " + supervisor_token
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/broker"
        api.supervisor_repository_broker({
            "owner": "supervisor:3", "attempt": 2, "purpose": "publish",
        })
        assert gateway.handler.responses[-1] == (
            409, {"error": "quality-verdict-required"})
        assert gateway.app.write_mints == 0
        pull_request = f"https://github.com/{REPOSITORY_NAME}/pull/42"
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/transition"
        api.broker_transition({
            "owner": "supervisor:3",
            "attempt": 2,
            "updates": {"pr_url": pull_request},
        })
        assert gateway.handler.responses[-1] == (
            409, {"error": "quality-verdict-required"})
        db = gateway._task_db()
        try:
            db.execute("UPDATE tasks SET pr_url=? WHERE task_id=?", (pull_request, task_id))
        finally:
            db.close()
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}"
        api.supervisor_result({
            "task_id": task_id,
            "status": "completed",
            "pr_url": pull_request,
            "claim_owner": "supervisor:3",
            "attempt": 2,
        })
        assert gateway.handler.responses[-1] == (
            409, {"error": "quality-verdict-required"})
        db = gateway._task_db()
        try:
            db.execute("UPDATE tasks SET pr_url=NULL WHERE task_id=?", (task_id,))
        finally:
            db.close()

        patch_digest = "sha256:" + hashlib.sha256(candidate["patch"].encode()).hexdigest()
        validation_digest = "sha256:" + hashlib.sha256(
            json.dumps(candidate["validation"], sort_keys=True).encode()).hexdigest()
        quality_payload = {
            "owner": "supervisor:3",
            "attempt": 2,
            "verdict": "PASS",
            "revision_digest": patch_digest,
            "policy_version": execution_claim["config_hash"],
            "score": 0.9,
            "review_topics": ["correctness"],
            "evidence": [
                "worker-validation:passed",
                "patch-digest:" + patch_digest,
                "validation-digest:" + validation_digest,
                "judge-score:0.900000",
                "quality-threshold:0.800000",
            ],
        }
        wrong_patch = dict(quality_payload, revision_digest="sha256:" + "b" * 64)
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/quality"
        api.supervisor_quality_verdict(wrong_patch)
        assert gateway.handler.responses[-1] == (409, {"error": "gate-revision-mismatch"})

        incomplete_evidence = dict(
            quality_payload,
            evidence=[item for item in quality_payload["evidence"]
                      if not item.startswith("validation-digest:")],
        )
        api.supervisor_quality_verdict(incomplete_evidence)
        assert gateway.handler.responses[-1] == (409, {"error": "quality-evidence-incomplete"})

        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/quality"
        api.supervisor_quality_verdict({
            **quality_payload,
            "score": 0.6,
            "evidence": [item.replace("0.900000", "0.600000") for item in quality_payload["evidence"]],
        })
        assert gateway.handler.responses[-1] == (
            409, {"error": "quality-verdict-threshold-mismatch"})

        api.supervisor_quality_verdict(quality_payload)
        assert gateway.handler.responses[-1][0] == 202

        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/publish"
        api.authorize_publication({"owner": "supervisor:3", "attempt": 2})
        assert gateway.handler.responses[-1] == (
            200, {"task_id": task_id, "authorized": True})

        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/broker"
        api.supervisor_repository_broker({
            "owner": "supervisor:3", "attempt": 2, "purpose": "publish",
        })
        assert gateway.handler.responses[-1][0] == 200
        assert gateway.handler.responses[-1][1]["token"] == "fixture-installation-write-token"
        assert gateway.app.write_mints == 1

        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}/transition"
        api.broker_transition({
            "owner": "supervisor:3",
            "attempt": 2,
            "updates": {"pr_url": pull_request},
        })
        assert gateway.handler.responses[-1][0] == 200
        gateway.handler.path = f"/api/v1/supervisor/tasks/{task_id}"
        api.supervisor_result({
            "task_id": task_id,
            "status": "completed",
            "pr_url": pull_request,
            "claim_owner": "supervisor:3",
            "attempt": 2,
        })
        assert gateway.handler.responses[-1] == (
            200, {"task_id": task_id, "status": "completed"})
        assert poll["poll_generation"] == 1


def test_reopened_material_issue_change_updates_evidence_without_new_parent(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    initial = _reconciler(gateway).poll(_provider([_item(state="CLOSED")]))
    task_id = _rows(gateway, "SELECT task_id FROM tasks")[0]["task_id"]
    _fail_task(gateway, task_id)

    changed = _reconciler(gateway).poll(_provider([
        _item(
            state="OPEN",
            title="Reopened: clarify the docs",
            body="Add the newly agreed usage details",
            updated_at="2026-01-02T10:00:00Z",
            issue_updated_at="2026-01-02T09:00:00Z",
        ),
    ]))
    duplicate = _reconciler(gateway).poll(_provider([
        _item(
            state="OPEN",
            title="Reopened: clarify the docs",
            body="Add the newly agreed usage details",
            updated_at="2026-01-02T10:00:00Z",
            issue_updated_at="2026-01-02T09:00:00Z",
        ),
    ]))
    rows = _rows(gateway, "SELECT task_id,issue,status FROM tasks")
    latest = _rows(
        gateway,
        """SELECT snapshot_json FROM issue_records
           WHERE repo=? AND issue=? ORDER BY created_at DESC,event_id DESC LIMIT 1""",
        (REPOSITORY_NAME, ISSUE_NUMBER),
    )

    assert changed["reused"] == 1
    assert initial["admitted"] == 1
    assert duplicate["admitted"] == 0
    assert len(rows) == 1
    assert rows[0]["task_id"] == task_id
    assert json.loads(latest[0]["snapshot_json"])["state"] == "open"
    assert json.loads(latest[0]["snapshot_json"])["title"] == "Reopened: clarify the docs"
    assert len(_rows(gateway, "SELECT * FROM task_source_revisions")) == 2

    gateway.handler.actions_repo = REPOSITORY_NAME
    gateway.handler.headers["Authorization"] = "Bearer verified-actions-identity"
    gateway.handler.path = f"/api/v1/tasks/{task_id}/retry"
    TaskAPI(gateway.handler, gateway).retry({
        "retry_key": "retry-after-edit",
        "poll_generation": duplicate["poll_generation"],
    })
    assert gateway.handler.responses[-1][0] == 202
    children = _rows(gateway, "SELECT task_id,retry_of FROM tasks WHERE retry_of=?", (task_id,))
    assert len(children) == 1
    assert children[0]["retry_of"] == task_id
    assert len(_rows(gateway, "SELECT * FROM tasks WHERE retry_of IS NULL")) == 1
    assert len(_rows(gateway, "SELECT * FROM task_source_revisions")) == 2


def test_reconciliation_restart_preserves_generation_and_task_identity(tmp_path):
    database_path = tmp_path / "tasks.sqlite3"
    first_gateway = GatewayFixture(database_path)
    first = _reconciler(first_gateway).poll(_provider([_item()]))
    task_id = _rows(first_gateway, "SELECT task_id FROM tasks")[0]["task_id"]

    restarted_gateway = GatewayFixture(database_path)
    restarted = _reconciler(restarted_gateway).poll(_provider([_item()]))
    stored_generation = _rows(
        restarted_gateway, "SELECT generation FROM ready_project_polls WHERE project_id=?",
        (PROJECT_ID,),
    )[0]["generation"]

    assert first["poll_generation"] == 1
    assert restarted["poll_generation"] == stored_generation == 2
    assert restarted["reused"] == 1
    assert len(_rows(restarted_gateway, "SELECT task_id FROM tasks")) == 1
    assert _rows(restarted_gateway, "SELECT task_id FROM tasks")[0]["task_id"] == task_id


def test_superseded_project_poll_cannot_admit_stale_ready_snapshot(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    reconciler = _reconciler(gateway)
    stale_generation = reconciler._begin_poll(PROJECT_ID)
    current_generation = reconciler._begin_poll(PROJECT_ID)
    stale_snapshot = _provider([_item()]).poll()
    current_snapshot = _provider([_item(status="In Progress")]).poll()

    stale = reconciler._apply(stale_snapshot, stale_generation)
    current = reconciler._apply(current_snapshot, current_generation)

    assert stale["status"] == "superseded"
    assert current["status"] == "reconciled"
    assert current["not_ready"] == 1
    assert _rows(gateway, "SELECT task_id FROM tasks") == []
    assert _rows(gateway, "SELECT readiness FROM ready_project_items")[0]["readiness"] == "not-ready"


def test_unsupported_project_content_is_counted_but_not_admitted(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    unsupported = {
        "id": "PVTI_pull_request",
        "updatedAt": ITEM_UPDATED_AT,
        "isArchived": False,
        "content": {"__typename": "PullRequest"},
        "fieldValues": {
            "nodes": [],
            "pageInfo": {"hasNextPage": False, "endCursor": None},
        },
    }
    result = _reconciler(gateway).poll(_provider([unsupported]))

    assert result["unsupported"] == 1
    assert result["items_seen"] == 0
    assert _rows(gateway, "SELECT task_id FROM tasks") == []
    assert _rows(gateway, "SELECT project_item_id FROM ready_project_items") == []


def test_malformed_graphql_issue_fails_closed_before_admission(tmp_path):
    gateway = GatewayFixture(tmp_path / "tasks.sqlite3")
    malformed = _item(issue_number=0)

    try:
        _reconciler(gateway).poll(_provider([malformed]))
    except ReadyReconciliationError as error:
        assert str(error) == "ready-project-issue-invalid"
    else:
        raise AssertionError("malformed issue was accepted")

    assert _rows(gateway, "SELECT task_id FROM tasks") == []
    assert _rows(gateway, "SELECT project_item_id FROM ready_project_items") == []


def test_provider_rejects_unknown_status_field_and_mutations():
    client = GraphQLFixture([_item()])
    provider = GitHubProjectsProvider(client, PROJECT_ID, "unknown-field")
    try:
        provider.poll()
    except ReadyReconciliationError as error:
        assert str(error) == "ready-project-status-field-invalid"
    else:
        raise AssertionError("unknown status field was accepted")

    client = GitHubGraphQLClient(APP_TOKEN)
    try:
        client.query("mutation { deleteProjectV2Item }", {})
    except ReadyReconciliationError as error:
        assert str(error) == "graphql-query-required"
    else:
        raise AssertionError("GraphQL mutation was accepted")


def test_graphql_client_uses_read_only_query_protocol():
    transport = GraphQLHTTPFixture()
    client = GitHubGraphQLClient(APP_TOKEN, opener=transport)

    result = client.query("query { viewer { login } }", {})

    assert result == {"viewer": {"login": "fixture"}}
    assert transport.request.full_url == GRAPHQL_URL
    assert transport.request.get_method() == "POST"
    assert transport.request.get_header("Authorization") == "Bearer " + APP_TOKEN
    assert transport.timeout == 30


def test_v3_task_database_migrates_without_losing_tasks(tmp_path):
    path = tmp_path / "legacy-v3.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute("""CREATE TABLE tasks (
        task_id TEXT PRIMARY KEY, repo TEXT NOT NULL, issue INTEGER,
        status TEXT NOT NULL, payload TEXT NOT NULL
    )""")
    connection.execute("""CREATE TABLE gate_verdicts (
        verdict_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, gate TEXT NOT NULL,
        verdict TEXT NOT NULL, revision_digest TEXT NOT NULL, patch_digest TEXT,
        evaluator TEXT NOT NULL, policy_version TEXT NOT NULL, rationale TEXT NOT NULL,
        findings_json TEXT NOT NULL, evidence_json TEXT NOT NULL, created_at REAL NOT NULL
    )""")
    connection.execute(
        "INSERT INTO tasks(task_id,repo,issue,status,payload) VALUES(?,?,?,?,?)",
        ("a" * 32, REPOSITORY_NAME, ISSUE_NUMBER, "queued", "{}"),
    )
    connection.execute(
        """INSERT INTO gate_verdicts(
            verdict_id,task_id,gate,verdict,revision_digest,evaluator,policy_version,
            rationale,findings_json,evidence_json,created_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
        ("legacy", "a" * 32, "preflight", "ACCEPT", "sha256:" + "b" * 64,
         "legacy-evaluator", "legacy-policy", "legacy gate record", "[]", "[]", 1.0),
    )
    connection.execute("PRAGMA user_version=3")
    connection.commit()
    connection.close()

    db = connect_task_database(str(path))
    try:
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION == 10
        assert db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='cancellation_requests'"
        ).fetchone() is not None
        assert tuple(db.execute("SELECT task_id,status FROM tasks").fetchone()) == (
            "a" * 32, "queued")
        assert db.execute(
            "SELECT contract_version FROM gate_verdicts WHERE verdict_id='legacy'"
        ).fetchone()[0] == 0
        assert db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='ready_project_items'"
        ).fetchone() is not None
        assert db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='ready_project_polls'"
        ).fetchone() is not None
    finally:
        db.close()
