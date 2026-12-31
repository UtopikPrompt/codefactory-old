"""Integration coverage for opaque task identifiers."""

import hashlib
import http.client
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

GATEWAY_DIR = Path(__file__).resolve().parent
REPOSITORY = GATEWAY_DIR.parents[1]
MANAGEMENT_TOKEN = "test-management-token-opaque-001"


def _request(method, path, payload=None, token=None, task_token=None):
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token is not None:
        headers["Authorization"] = f"token {token}"
    if task_token is not None:
        headers["Authorization"] = f"Bearer {task_token}"
    connection = http.client.HTTPConnection("127.0.0.1", 8000, timeout=3)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        raw = response.read()
        return response.status, json.loads(raw) if raw else None
    finally:
        connection.close()


def _gateway_environment(tmp_path):
    chart_files = REPOSITORY / "helm/orchestrator/files"
    catalog = (chart_files / "agent-catalog.yaml").read_text()
    catalog_schema = (chart_files / "agent-catalog.schema.json").read_text()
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
    environment = os.environ.copy()
    for name in list(environment):
        if name.startswith(("GITHUB_", "CODEFACTORY_AUTH_")):
            environment.pop(name)
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    private_path = tmp_path / "task-signing-private.pem"
    public_path = tmp_path / "task-signing-public.pem"
    private_path.write_bytes(private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ))
    public_path.write_bytes(private_key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ))
    environment.update({
        "AGENT_CONFIG_HASH": hashlib.sha256((catalog + catalog_schema + runtime).encode()).hexdigest(),
        "AGENT_CONFIG_VERSION": "1",
        "AGENT_CATALOG_YAML": catalog,
        "AGENT_CATALOG_SCHEMA_JSON": catalog_schema,
        "AGENT_RUNTIME_CONFIG_JSON": runtime,
        "GATEWAY_TRANSPORT_MODE": "local-http",
        "GITHUB_APP_ID": "1",
        "GITHUB_APP_PRIVATE_KEY_FILE": str(tmp_path / "unused-private-key.pem"),
        "GITHUB_OIDC_AUDIENCE": "https://gateway.test/tasks",
        "GITHUB_REPOSITORY_POLICIES": "[]",
        "GITHUB_PROJECT_ID": "PVT_fixture",
        "GITHUB_WORKFLOW_POLICY": json.dumps({
            "ref": "refs/heads/main",
            "workflow": ".github/workflows/drain.yaml",
            "events": ["workflow_dispatch"],
        }),
        "MANAGEMENT_SERVICE_TOKEN": MANAGEMENT_TOKEN,
        "TASK_SIGNING_PUBLIC_KEY_FILE": str(public_path),
        "TASK_DB_PATH": str(tmp_path / "tasks.sqlite3"),
    })
    return environment, private_path


def _wait_until_ready(process):
    for _ in range(50):
        if process.poll() is not None:
            raise AssertionError(f"gateway exited with {process.returncode}")
        try:
            status, body = _request("GET", "/healthz")
            if status == 200 and body == {"status": "ok"}:
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError("gateway did not become ready")


def test_gateway_uses_only_exact_opaque_task_ids(tmp_path):
    environment, private_path = _gateway_environment(tmp_path)
    process = subprocess.Popen(
        [sys.executable, "server.py"],
        cwd=GATEWAY_DIR,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        _wait_until_ready(process)
        assert _request("GET", "/api/v1/tasks", token=MANAGEMENT_TOKEN)[0] == 200
        reconcile = _request(
            "POST", "/api/v1/projects/ready/reconcile", {}, token=MANAGEMENT_TOKEN
        )
        assert reconcile == (
            503, {"error": "ready-reconciliation-unavailable"})

        task_id = uuid.uuid4().hex
        now = int(time.time())
        task_capability = jwt.encode({
            "iss": "codefactory-supervisor",
            "aud": "codefactory-gateway",
            "iat": now,
            "exp": now + 900,
            "jti": uuid.uuid4().hex,
            "purpose": "task-capability",
            "task_id": task_id,
            "repo": "org/repo",
            "issue_number": 2,
            "attempt": 1,
        }, private_path.read_bytes(), algorithm="RS256")
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            rows = (
                (task_id, "org/repo", 2),
                ("2", "org/other", 3),
            )
            database.executemany(
                """INSERT INTO tasks(task_id,repo,issue,status,payload,role,attempts,
                                     signing_envelope,signing_envelope_hash,config_version,
                                     config_hash,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    (
                        stored_id,
                        repo,
                        issue,
                        "running",
                        json.dumps({
                            "repo": repo,
                            "issue_number": issue,
                            "task_id": stored_id,
                            "repository_auth": "github-app",
                        }),
                        "coder",
                        1,
                        task_capability if stored_id == task_id else None,
                        hashlib.sha256(task_capability.encode()).hexdigest()
                        if stored_id == task_id else None,
                        "1",
                        environment["AGENT_CONFIG_HASH"],
                        time.time(),
                        time.time(),
                    )
                    for stored_id, repo, issue in rows
                ],
            )
            database.execute(
                "INSERT INTO ready_project_polls(project_id,generation) VALUES(?,1)",
                ("PVT_fixture",),
            )
            database.execute("""INSERT INTO ready_project_items(
                project_item_id,project_id,repo,issue,readiness,snapshot_digest,snapshot_json,
                poll_generation,task_id,created_at,updated_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (
                "PVTI_fixture", "PVT_fixture", "org/repo", 2, "ready",
                "sha256:" + "a" * 64, "{}", 1, task_id, time.time(), time.time(),
            ))

        assert _request(
            "POST", "/api/v1/tasks/spawn", {}, token=MANAGEMENT_TOKEN
        )[0] == 404
        assert _request(
            "POST", f"/api/v1/tasks/{uuid.uuid4().hex}/feedback",
            {"provider_event_id": "comment-1", "kind": "comment",
             "disposition": "in_scope", "summary": "change this"},
            token=MANAGEMENT_TOKEN,
        )[0] == 404
        assert _request(
            "GET", "/api/v1/modules", token=MANAGEMENT_TOKEN
        )[0] == 404
        assert _request(
            "POST", "/api/v1/modules/register",
            {"name": "shadow", "api_version": "1", "status": "active",
             "config_digest": "sha256:" + "a" * 64, "owner": "operator"},
            token=MANAGEMENT_TOKEN,
        )[0] == 404
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            assert database.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 2

        assert _request(
            "GET", "/api/v1/tasks/2?repo=org%2Fother", token=MANAGEMENT_TOKEN
        )[0] == 400
        detail = _request(
            "GET", f"/api/v1/tasks/{task_id}", token=MANAGEMENT_TOKEN
        )
        assert detail[0] == 200
        assert detail[1]["task_id"] == task_id
        assert re.fullmatch(r"[0-9a-f]{32}", detail[1]["task_id"])
        assert uuid.UUID(hex=detail[1]["task_id"]).hex == detail[1]["task_id"]
        assert uuid.UUID(hex=detail[1]["task_id"]).version == 4
        assert detail[1]["issue_number"] == 2

        mismatched = {
            "task_id": 2,
            "repo": "org/repo",
            "issue_number": 2,
            "status": "candidate_failed",
            "error": "validation-failed",
            "attempt": 1,
        }
        assert _request(
            "POST", f"/api/v1/tasks/{task_id}", mismatched, task_token=task_capability
        )[0] == 400
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            assert database.execute(
                "SELECT result FROM tasks WHERE task_id=?", (task_id,)
            ).fetchone()[0] is None

        result = {
            "task_id": task_id,
            "repo": "org/repo",
            "issue_number": 2,
            "status": "candidate",
            "validation": {"status": "passed"},
            "patch": "verified candidate",
            "attempt": 1,
        }
        owner = "ready-workflow"
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            database.execute(
                "UPDATE tasks SET claim_owner=? WHERE task_id=?",
                (owner, task_id),
            )
        assert _request(
            "POST", f"/api/v1/tasks/{task_id}", result, task_token=task_capability
        )[0] == 200
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            stored = database.execute(
                "SELECT task_id,issue,result FROM tasks WHERE task_id=?", (task_id,)
            ).fetchone()
        assert stored[:2] == (task_id, 2)
        assert json.loads(stored[2]) == result

        broker_token = jwt.encode({
            "iss": "codefactory-supervisor",
            "aud": "codefactory-gateway",
            "iat": now,
            "exp": now + 900,
            "jti": uuid.uuid4().hex,
            "purpose": "supervisor-broker",
        }, private_path.read_bytes(), algorithm="RS256")
        publish_broker = {
            "owner": owner,
            "attempt": 1,
            "purpose": "publish",
        }
        assert _request(
            "POST", f"/api/v1/supervisor/tasks/{task_id}/broker",
            publish_broker, task_token=broker_token,
        )[0] == 409
        with sqlite3.connect(environment["TASK_DB_PATH"]) as database:
            config_hash = database.execute(
                "SELECT config_hash FROM tasks WHERE task_id=?", (task_id,)
            ).fetchone()[0]
        patch_digest = "sha256:" + hashlib.sha256(result["patch"].encode()).hexdigest()
        validation_digest = "sha256:" + hashlib.sha256(
            json.dumps(result["validation"], sort_keys=True).encode()).hexdigest()
        quality = {
            "owner": owner,
            "attempt": 1,
            "verdict": "PASS",
            "revision_digest": patch_digest,
            "policy_version": config_hash,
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
        assert _request(
            "POST", f"/api/v1/supervisor/tasks/{task_id}/quality",
            quality, task_token=broker_token,
        )[0] == 202
        pr_url = "https://github.com/org/repo/pull/42"
        transition = {
            "owner": owner,
            "attempt": 1,
            "updates": {"pr_url": pr_url},
        }
        assert _request(
            "POST", f"/api/v1/supervisor/tasks/{task_id}/transition",
            transition, task_token=broker_token,
        )[0] == 200
        completed = {
            "task_id": task_id,
            "status": "completed",
            "pr_url": pr_url,
            "claim_owner": owner,
            "attempt": 1,
        }
        assert _request(
            "POST", f"/api/v1/supervisor/tasks/{task_id}",
            completed, task_token=broker_token,
        )[0] == 200
        ready = _request("GET", f"/api/v1/tasks/{task_id}", token=MANAGEMENT_TOKEN)
        assert ready[0] == 200
        assert ready[1]["status"] == "completed"
        assert ready[1]["result"]["pr_url"] == pr_url
        assert any(
            gate["gate"] == "quality" and gate["verdict"] == "PASS"
            for gate in ready[1]["gate_verdicts"])
    finally:
        process.terminate()
        try:
            output, _ = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            output, _ = process.communicate()
        if process.returncode not in (-15, 0):
            raise AssertionError(output)
