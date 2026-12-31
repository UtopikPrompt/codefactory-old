"""Gateway v7 task intake, Ready reconciliation, broker, and result operations."""

import hashlib
import json
import os
import re
import secrets
import threading
import time

from ready_reconciliation import (
    GitHubGraphQLClient,
    GitHubProjectsProvider,
    ReadyReconciler,
    ReadyReconciliationError,
)
from task_store import (
    claim_webhook_delivery,
    current_plan_set,
    current_source_revision,
    ensure_task_source_revision,
    finish_webhook_delivery,
    record_task_plan,
    renew_webhook_delivery,
    root_task_id,
)

WEBHOOK_HEARTBEAT_INTERVAL_SECONDS = 20

EVENT_REASONS = {
    "no-op-edit", "empty-or-invalid-edits", "invalid-generation-output", "invalid-generated-edit",
    "edit-outside-policy", "unsafe-edit-path", "protected-edit-path", "secret-in-model-context",
    "edits-not-applied", "empty-patch", "validation-failed", "validation-output-too-large",
    "coder-http-error", "worker-result-timeout", "worker-candidate-failed", "candidate-patch-edits-mismatch",
    "candidate-edit-set-mismatch", "candidate-validation-not-passed", "task-execution-failed",
    "max-total-attempts-exhausted", "planner-credential-required", "planner-output-invalid",
    "judge-credential-required", "judge-score-invalid", "task-authentication-unsupported",
    "task-catalog-hash-mismatch", "task-catalog-schema-invalid", "task-catalog-version-unsupported",
    "task-catalog-role-set-invalid", "task-catalog-role-invalid", "task-catalog-capability-boundary-invalid",
    "pr-policy-required", "pr-base-branch-not-allowed", "pr-reviewer-policy-invalid",
    "pr-publication-credential-required", "candidate-publish-data-missing", "base-branch-changed",
    "existing-task-branch-conflict", "existing-pr-policy-conflict", "pr-creation-unverified", "pr-identity-invalid",
    "judge-rejected", "checkpoint-store-unavailable",
    "ready-revoked",
}
EVENT_TOPICS = ("tests", "correctness", "security", "scope", "patch-integrity")
FAILURE_DETAIL_CODES = {
    "validation": {"nonzero-exit"},
    "execution": {"timeout", "os-error", "json-error", "http-error", "unexpected"},
    "worker-edit-filter": {"no-op-edit"},
    "judge": {"review-rejected"},
}


def safe_edit_rejections(rejections):
    if not isinstance(rejections, list) or not 1 <= len(rejections) <= 8:
        return None
    safe, indexes = [], set()
    for item in rejections:
        if not isinstance(item, dict):
            return None
        index, path = item.get("edit_index"), item.get("path")
        if (item.get("stage") != "worker-edit-filter" or item.get("reason") != "no-op-edit"
                or type(index) is not int or not 0 <= index < 8 or index in indexes
                or not isinstance(path, str) or not 1 <= len(path) <= 256 or not path.isprintable()
                or path.startswith("/") or "\\" in path
                or any(part in ("", ".", "..") for part in path.split("/"))):
            return None
        indexes.add(index)
        safe.append({"stage": "worker-edit-filter", "reason": "no-op-edit",
                     "edit_index": index, "path": path})
    return safe


def safe_failure_details(details):
    if not isinstance(details, dict):
        return None
    stage, code = details.get("stage"), details.get("code")
    if stage not in FAILURE_DETAIL_CODES or code not in FAILURE_DETAIL_CODES.get(stage, set()):
        return None
    if stage == "judge":
        summary = details.get("summary")
        if (not isinstance(summary, str) or not 1 <= len(summary) <= 500
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ,.;:!?()'-]*", summary)
                or re.search(r"https?://|bearer|api[-_ ]?key|token|password|secret|credential|private",
                             summary, re.IGNORECASE)):
            return None
        return {"stage": stage, "code": code, "summary": summary}
    safe = {"stage": stage, "code": code}
    for key, maximum in (("exit_status", 255), ("duration_ms", 600000), ("output_bytes", 65536)):
        value = details.get(key)
        if type(value) is int and (-maximum if key == "exit_status" else 0) <= value <= maximum:
            safe[key] = value
    rejections = safe_edit_rejections(details.get("edit_rejections"))
    if stage == "worker-edit-filter":
        return {**safe, "edit_rejections": rejections} if rejections else None
    if rejections:
        safe["edit_rejections"] = rejections
    return safe


def append_event(db, task_id, attempt, actor, action, outcome, *, reason=None,
                 validation_status=None, score=None, review_topics=(),
                 failure_details=None):
    if not re.fullmatch(r"[0-9a-f]{32}", task_id):
        raise ValueError("invalid-task-id")
    actor = actor if actor in ("supervisor", "worker", "judge") else "supervisor"
    action = action if action in ("claim", "plan", "dispatch", "candidate", "review", "publish", "task") else "task"
    outcome = outcome if outcome in (
        "started", "recorded", "reused", "dispatched", "returned", "failed",
        "accepted", "rejected", "retrying", "completed",
    ) else "recorded"
    topics = [topic for topic in EVENT_TOPICS if topic in review_topics]
    db.execute("""INSERT INTO task_events(
        task_id,created_at,attempt,actor,action,outcome,reason,validation_status,
        score,review_topics,failure_details) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
        (task_id, time.time(), max(1, min(8, int(attempt))), actor, action, outcome,
         reason if reason in EVENT_REASONS else None,
         validation_status if validation_status in ("passed", "failed", "not-run") else None,
         score if type(score) in (int, float) and 0 <= score <= 1 else None,
         json.dumps(topics), json.dumps(safe_failure_details(failure_details), sort_keys=True)
         if safe_failure_details(failure_details) else None))
    db.execute("""DELETE FROM task_events WHERE task_id=? AND event_id NOT IN
        (SELECT event_id FROM task_events WHERE task_id=? ORDER BY event_id DESC LIMIT 128)""",
               (task_id, task_id))


def operational_events(db, task_id):
    result = []
    for row in db.execute("SELECT * FROM task_events WHERE task_id=? ORDER BY event_id", (task_id,)):
        try:
            topics = json.loads(row["review_topics"])
        except (TypeError, ValueError):
            topics = []
        try:
            details = safe_failure_details(json.loads(row["failure_details"] or "null"))
        except (TypeError, ValueError):
            details = None
        result.append({
            "timestamp": row["created_at"],
            "attempt": row["attempt"],
            "actor": row["actor"],
            "action": row["action"],
            "outcome": row["outcome"],
            "reason": row["reason"],
            "validation_status": row["validation_status"],
            "score": row["score"],
            "review_topics": [topic for topic in EVENT_TOPICS if isinstance(topics, list) and topic in topics],
            "failure_details": details,
        })
    return result


def coordination_summary(task):
    guidance = None
    try:
        stored = json.loads(task["retry_feedback"] or "null")
    except (ValueError, TypeError):
        stored = None
    if (isinstance(stored, dict) and stored.get("stage") in ("supervisor", "worker", "judge")
            and type(stored.get("attempt")) is int and 1 <= stored["attempt"] <= 8):
        topics = stored.get("review_topics")
        guidance = {
            "stage": stored["stage"], "attempt": stored["attempt"],
            "review_topics": [topic for topic in EVENT_TOPICS
                              if isinstance(topics, list) and topic in topics],
        }
    return {"plan_recorded": bool(task["plan"]), "retry_guidance": guidance}


DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")


def _safe_summary(value, maximum=500):
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not 1 <= len(value) <= maximum or not value.isprintable():
        return None
    if re.search(r"bearer|api[-_ ]?key|token|password|secret|credential|private key",
                 value, re.IGNORECASE):
        return None
    return value


def _append_audit(db, task_id, actor, action, object_type, object_id, payload):
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    db.execute("""INSERT INTO audit_ledger(
        audit_id,task_id,actor,action,object_type,object_id,digest,payload_json,created_at
    ) VALUES(?,?,?,?,?,?,?,?,?)""", (
        hashlib.sha256((canonical + "|" + str(time.time_ns())).encode()).hexdigest(),
        task_id, actor, action, object_type, object_id,
        hashlib.sha256(canonical.encode()).hexdigest(), canonical, time.time(),
    ))


def _latest_gate_verdict(db, task_id, gate, revision_digest):
    return db.execute("""SELECT * FROM gate_verdicts
        WHERE task_id=? AND gate=? AND revision_digest=? AND contract_version=1
        ORDER BY created_at DESC,rowid DESC LIMIT 1""",
                      (task_id, gate, revision_digest)).fetchone()


def _quality_gate_accepted(db, task):
    try:
        candidate = json.loads(task["result"] or "{}")
    except (TypeError, ValueError):
        return False
    patch = candidate.get("patch") if isinstance(candidate, dict) else None
    if not isinstance(patch, str) or not patch:
        return False
    digest = "sha256:" + hashlib.sha256(patch.encode()).hexdigest()
    verdict = _latest_gate_verdict(db, task["task_id"], "quality", digest)
    source = current_source_revision(db, task["task_id"])
    source_id = source["source_revision_id"] if source else None
    if (not verdict or verdict["verdict"] != "PASS" or verdict["patch_digest"] != digest
            or verdict["evaluator"] != "judge"
            or verdict["policy_version"] != task["config_hash"]
            or verdict["source_revision_id"] != source_id):
        return False
    try:
        evidence = json.loads(verdict["evidence_json"])
    except (TypeError, ValueError):
        return False
    return (verdict["evaluator"] == "judge"
            and verdict["policy_version"] == task["config_hash"]
            and verdict["source_revision_id"] == source_id
            and isinstance(evidence, list)
            and "worker-validation:passed" in evidence
            and "patch-digest:" + digest in evidence)


def _ready_project_row(db, gateway, task):
    project_id = gateway._github_project_id()
    if not isinstance(project_id, str) or not project_id:
        return None
    return db.execute("""SELECT project_id,project_item_id,readiness,poll_generation,updated_at
        FROM ready_project_items
        WHERE project_id=? AND lower(repo)=lower(?) AND issue=?
        ORDER BY updated_at DESC LIMIT 1""",
                      (project_id, task["repo"], task["issue"])).fetchone()


class TaskAPI:
    def __init__(self, handler, gateway):
        self.handler = handler
        self.gateway = gateway

    def _task_id(self, prefix="/api/v1/tasks/"):
        path = self.gateway.urlsplit(self.handler.path).path
        task_id = path.removeprefix(prefix).split("/", 1)[0]
        return self.gateway._validate_assigned_task_id(task_id)

    def _task_row(self, task_id):
        db = self.gateway._task_db()
        try:
            return db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        finally:
            db.close()

    def list_tasks(self):
        gateway, handler = self.gateway, self.handler
        query = gateway.parse_qs(gateway.urlsplit(handler.path).query, keep_blank_values=True)
        if set(query) - {"repo", "status", "limit", "offset"} or any(len(v) != 1 for v in query.values()):
            handler._json(400, {"error": "invalid-task-query"})
            return
        try:
            limit = int(query.get("limit", ["50"])[0])
            offset = int(query.get("offset", ["0"])[0])
            if not 1 <= limit <= 100 or not 0 <= offset <= 1000000:
                raise ValueError()
        except (TypeError, ValueError):
            handler._json(400, {"error": "invalid-task-query"})
            return
        clauses, params = [], []
        if "repo" in query:
            gateway._identity({"repo": query["repo"][0]})
            clauses.append("lower(repo)=lower(?)")
            params.append(query["repo"][0])
        if "status" in query:
            if query["status"][0] not in ("queued", "running", "completed", "failed"):
                handler._json(400, {"error": "invalid-task-query"})
                return
            clauses.append("status=?")
            params.append(query["status"][0])
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        db = gateway._task_db()
        try:
            total = db.execute("SELECT COUNT(*) FROM tasks" + where, params).fetchone()[0]
            rows = db.execute(
                "SELECT task_id,repo,issue AS issue_number,status,role,retry_of,attempts,"
                "config_version,config_hash FROM tasks" + where
                + " ORDER BY rowid DESC LIMIT ? OFFSET ?", [*params, limit, offset]).fetchall()
            handler._json(200, {"tasks": [dict(row) for row in rows], "total": total,
                                "limit": limit, "offset": offset})
        finally:
            db.close()

    def lookup(self, db):
        task_id = self._task_id()
        query = self.gateway.parse_qs(self.gateway.urlsplit(self.handler.path).query)
        row = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        repo = query.get("repo", [None])[0]
        if row and repo and repo.lower() != row["repo"].lower():
            raise PermissionError("repository-mismatch")
        return row

    def get_task(self):
        gateway, handler = self.gateway, self.handler
        db = gateway._task_db()
        try:
            task = self.lookup(db)
            if task is None:
                handler._json(404, {"error": "task-not-found"})
                return
            issue_record = db.execute(
                "SELECT event_id,snapshot_digest,ready_state,ready_at,ready_actor "
                "FROM issue_records WHERE task_id=? ORDER BY created_at DESC LIMIT 1",
                (task["task_id"],)).fetchone()
            source_revision = current_source_revision(db, task["task_id"])
            plan_set = current_plan_set(db, task["task_id"])
            ready_reconciliation = db.execute(
                """SELECT project_id,project_item_id,readiness,snapshot_digest,updated_at
                   FROM ready_project_items WHERE task_id=? ORDER BY updated_at DESC LIMIT 1""",
                (task["task_id"],)).fetchone()
            gates = db.execute(
                "SELECT gate,verdict,revision_digest,patch_digest,evaluator,policy_version,"
                "contract_version,plan_set_revision_id,source_revision_id,"
                "rationale,findings_json,evidence_json,created_at "
                "FROM gate_verdicts WHERE task_id=? ORDER BY created_at DESC LIMIT 16",
                (task["task_id"],)).fetchall()
            cancellations = db.execute(
                """SELECT attempt,status,outcome,updated_at FROM cancellation_requests
                   WHERE task_id=? ORDER BY attempt DESC LIMIT 8""",
                (task["task_id"],)).fetchall()
            handler._json(200, {
                "task_id": task["task_id"], "repo": task["repo"], "issue_number": task["issue"],
                "status": task["status"], "result": json.loads(task["result"]) if task["result"] else None,
                "plan": task["plan"],
                "plan_digest": ("sha256:" + hashlib.sha256(task["plan"].encode()).hexdigest()
                                if task["plan"] else None),
                "source_revision": ({
                    "source_revision_id": source_revision["source_revision_id"],
                    "revision": source_revision["revision"],
                    "snapshot_digest": source_revision["snapshot_digest"],
                    "issue_record_event_id": source_revision["issue_record_event_id"],
                } if source_revision else None),
                "plan_set_revision_id": plan_set["plan_set_revision_id"] if plan_set else None,
                "plan_set_digest": plan_set["fingerprint"] if plan_set else None,
                "plan_set_current": plan_set["current"] if plan_set else False,
                "plan_set_entries": plan_set["entries"] if plan_set else [],
                "role": task["role"], "retry_of": task["retry_of"], "attempts": task["attempts"],
                "config_version": task["config_version"], "config_hash": task["config_hash"],
                "retry_task_id": next((r[0] for r in db.execute(
                    "SELECT task_id FROM tasks WHERE retry_of=?", (task["task_id"],))), None),
                "job": json.loads(task["job"]) if task["job"] else None,
                "coordination": coordination_summary(task),
                "events": operational_events(db, task["task_id"]),
                "issue_record": dict(issue_record) if issue_record else None,
                "ready_reconciliation": dict(ready_reconciliation) if ready_reconciliation else None,
                "gate_verdicts": [dict(row) for row in gates],
                "cancellation_requests": [dict(row) for row in cancellations],
            })
        except PermissionError:
            handler._json(403, {"error": "repository-mismatch"})
        finally:
            db.close()

    def gate_verdict(self, payload):
        gateway, handler = self.gateway, self.handler
        task_id = self._task_id(prefix="/api/v1/tasks/")
        gate = gateway.urlsplit(handler.path).path.rsplit("/", 1)[-1]
        if gate != "preflight":
            raise ValueError("invalid-gate")
        required = {"verdict", "revision_digest", "evaluator", "policy_version", "rationale",
                    "findings", "evidence"}
        if set(payload) - required or not required.issubset(payload):
            raise ValueError("invalid-gate-verdict")
        verdict = payload["verdict"]
        allowed = {"ACCEPT", "REVISE", "BLOCK"}
        revision_digest = payload["revision_digest"]
        evaluator = payload["evaluator"]
        policy_version = payload["policy_version"]
        rationale = _safe_summary(payload["rationale"], 2000)
        findings = payload["findings"]
        evidence = payload["evidence"]
        if (verdict not in allowed or not isinstance(revision_digest, str)
                or not DIGEST.fullmatch(revision_digest)
                or not isinstance(evaluator, str) or len(evaluator) > 128
                or not re.fullmatch(r"[A-Za-z0-9._:@/-]{1,128}", evaluator)
                or not isinstance(policy_version, str) or len(policy_version) > 128
                or not re.fullmatch(r"[A-Za-z0-9._:+/-]{1,128}", policy_version)
                or rationale is None or not isinstance(findings, list) or len(findings) > 50
                or not isinstance(evidence, list) or len(evidence) > 50):
            raise ValueError("invalid-gate-verdict")
        findings = [item for item in findings if isinstance(item, str) and len(item) <= 500][:50]
        evidence = [item for item in evidence if isinstance(item, str) and len(item) <= 500][:50]
        if len(findings) != len(payload["findings"]) or len(evidence) != len(payload["evidence"]):
            raise ValueError("invalid-gate-verdict")
        gateway._reject_credentials({
            "evaluator": evaluator, "policy_version": policy_version,
            "rationale": rationale, "findings": findings, "evidence": evidence,
        })
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task:
                db.rollback()
                handler._json(404, {"error": "task-not-found"})
                return
            plan = task["plan"]
            plan_set = current_plan_set(db, task_id)
            source = current_source_revision(db, task_id)
            if not plan or not plan_set or not plan_set["current"] or not source:
                db.rollback()
                handler._json(409, {"error": "gate-revision-unavailable"})
                return
            expected = plan_set["fingerprint"]
            if revision_digest != expected:
                db.rollback()
                handler._json(409, {"error": "gate-revision-mismatch"})
                return
            canonical = json.dumps({
                "gate": gate, "verdict": verdict, "revision_digest": revision_digest,
                "patch_digest": None, "evaluator": evaluator,
                "policy_version": policy_version, "contract_version": 1,
                "plan_set_revision_id": plan_set["plan_set_revision_id"],
                "source_revision_id": source["source_revision_id"],
                "rationale": rationale,
                "findings": findings, "evidence": evidence,
            }, sort_keys=True, separators=(",", ":"))
            verdict_id = "v-" + hashlib.sha256((task_id + "|" + canonical).encode()).hexdigest()[:32]
            existing = db.execute("SELECT * FROM gate_verdicts WHERE verdict_id=?", (verdict_id,)).fetchone()
            if existing:
                db.commit()
                handler._json(200, {"verdict_id": verdict_id, "task_id": task_id,
                                    "gate": gate, "verdict": verdict, "replayed": True})
                return
            prior_revision = db.execute(
                """SELECT verdict_id FROM gate_verdicts
                   WHERE task_id=? AND gate=? AND revision_digest=?
                     AND contract_version=1 LIMIT 1""",
                (task_id, gate, revision_digest),
            ).fetchone()
            if prior_revision:
                db.commit()
                handler._json(409, {"error": "gate-verdict-conflict"})
                return
            if task["status"] != "queued" or task["job_ack"]:
                db.rollback()
                handler._json(409, {"error": "preflight-window-closed"})
                return
            db.execute("""INSERT INTO gate_verdicts(
                verdict_id,task_id,gate,verdict,revision_digest,patch_digest,evaluator,
                policy_version,contract_version,rationale,findings_json,evidence_json,
                plan_set_revision_id,source_revision_id,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", (
                verdict_id, task_id, gate, verdict, revision_digest, None, evaluator,
                policy_version, 1, rationale, json.dumps(findings, sort_keys=True),
                json.dumps(evidence, sort_keys=True), plan_set["plan_set_revision_id"],
                source["source_revision_id"], time.time(),
            ))
            _append_audit(db, task_id, evaluator, "gate-verdict-recorded", "gate-verdict",
                          verdict_id, {"gate": gate, "verdict": verdict,
                                       "revision_digest": revision_digest,
                                       "patch_digest": None,
                                       "policy_version": policy_version})
            db.commit()
            handler._json(202, {"verdict_id": verdict_id, "task_id": task_id,
                                "gate": gate, "verdict": verdict, "replayed": False})
        except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
            db.rollback()
            raise
        finally:
            db.close()

    def supervisor_quality_verdict(self, payload):
        self._broker_claims()
        handler, gateway = self.handler, self.gateway
        task_id = gateway.urlsplit(handler.path).path.split("/")[-2]
        required = {
            "owner", "attempt", "verdict", "revision_digest", "policy_version",
            "score", "review_topics", "evidence",
        }
        if (set(payload) != required
                or not isinstance(payload["owner"], str)
                or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", payload["owner"])
                or type(payload["attempt"]) is not int or payload["attempt"] < 1
                or payload["verdict"] not in ("PASS", "REVISE")
                or not isinstance(payload["revision_digest"], str)
                or not DIGEST.fullmatch(payload["revision_digest"])
                or not isinstance(payload["policy_version"], str)
                or not re.fullmatch(r"[A-Za-z0-9._:+/-]{1,128}", payload["policy_version"])
                or type(payload["score"]) not in (int, float)
                or not 0 <= payload["score"] <= 1
                or not isinstance(payload["review_topics"], list)
                or len(payload["review_topics"]) > 5
                or any(topic not in EVENT_TOPICS for topic in payload["review_topics"])
                or not isinstance(payload["evidence"], list)
                or not 2 <= len(payload["evidence"]) <= 50
                or any(not isinstance(item, str) or len(item) > 500
                       for item in payload["evidence"])):
            raise ValueError("invalid-quality-verdict")

        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                db.rollback()
                handler._json(404, {"error": "task-not-found"})
                return
            if (task["status"] != "running" or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"]
                    or task["config_hash"] != payload["policy_version"]):
                db.rollback()
                handler._json(409, {"error": "task-claim-lost"})
                return
            ready_item = _ready_project_row(db, gateway, task)
            if not ready_item or ready_item["readiness"] != "ready":
                db.rollback()
                handler._json(409, {"error": "issue-not-ready"})
                return
            config = db.execute(
                "SELECT runtime_config FROM agent_config_versions WHERE config_hash=?",
                (task["config_hash"],),
            ).fetchone()
            if config is None:
                db.rollback()
                handler._json(409, {"error": "quality-policy-unavailable"})
                return
            try:
                runtime_config = json.loads(config["runtime_config"])
                threshold = runtime_config["threshold"]
            except (KeyError, TypeError, ValueError):
                threshold = None
            if type(threshold) not in (int, float) or not 0 <= threshold <= 1:
                db.rollback()
                handler._json(409, {"error": "quality-policy-unavailable"})
                return
            expected_verdict = "PASS" if payload["score"] >= threshold else "REVISE"
            if payload["verdict"] != expected_verdict:
                db.rollback()
                handler._json(409, {"error": "quality-verdict-threshold-mismatch"})
                return
            try:
                candidate = json.loads(task["result"] or "{}")
            except (TypeError, ValueError):
                candidate = {}
            patch = candidate.get("patch") if isinstance(candidate, dict) else None
            validation = candidate.get("validation") if isinstance(candidate, dict) else None
            if (not isinstance(patch, str) or not patch
                    or not isinstance(validation, dict) or validation.get("status") != "passed"):
                db.rollback()
                handler._json(409, {"error": "quality-evidence-unavailable"})
                return
            patch_digest = "sha256:" + hashlib.sha256(patch.encode()).hexdigest()
            if payload["revision_digest"] != patch_digest:
                db.rollback()
                handler._json(409, {"error": "gate-revision-mismatch"})
                return
            validation_digest = "sha256:" + hashlib.sha256(
                json.dumps(validation, sort_keys=True).encode()).hexdigest()
            if not any(item == "worker-validation:passed" for item in payload["evidence"]):
                db.rollback()
                handler._json(409, {"error": "quality-evidence-incomplete"})
                return
            required_evidence = {
                "patch-digest:" + patch_digest,
                "validation-digest:" + validation_digest,
                "judge-score:" + format(payload["score"], ".6f"),
                "quality-threshold:" + format(threshold, ".6f"),
            }
            if not required_evidence.issubset(payload["evidence"]):
                db.rollback()
                handler._json(409, {"error": "quality-evidence-incomplete"})
                return
            gateway._reject_credentials({"evidence": payload["evidence"]})
            rationale = ("Judge accepted the validated patch."
                         if payload["verdict"] == "PASS"
                         else "Judge requested revision of the validated patch.")
            findings = [topic for topic in EVENT_TOPICS if topic in payload["review_topics"]]
            source_revision = current_source_revision(db, task_id)
            source_revision_id = (
                source_revision["source_revision_id"] if source_revision else None)
            canonical = json.dumps({
                "gate": "quality", "verdict": payload["verdict"],
                "revision_digest": patch_digest, "patch_digest": patch_digest,
                "evaluator": "judge", "policy_version": payload["policy_version"],
                "contract_version": 1,
                "source_revision_id": source_revision_id,
                "rationale": rationale, "findings": findings,
                "evidence": payload["evidence"],
            }, sort_keys=True, separators=(",", ":"))
            verdict_id = "v-" + hashlib.sha256(
                (task_id + "|" + canonical).encode()).hexdigest()[:32]
            existing = db.execute(
                "SELECT * FROM gate_verdicts WHERE verdict_id=?", (verdict_id,)).fetchone()
            if existing:
                db.commit()
                handler._json(200, {
                    "verdict_id": verdict_id, "task_id": task_id,
                    "gate": "quality", "verdict": payload["verdict"], "replayed": True,
                })
                return
            prior_revision = db.execute(
                """SELECT verdict_id FROM gate_verdicts
                   WHERE task_id=? AND gate='quality' AND revision_digest=?
                     AND contract_version=1 AND source_revision_id IS ? LIMIT 1""",
                (task_id, patch_digest, source_revision_id),
            ).fetchone()
            if prior_revision:
                db.commit()
                handler._json(409, {"error": "gate-verdict-conflict"})
                return
            db.execute("""INSERT INTO gate_verdicts(
                verdict_id,task_id,gate,verdict,revision_digest,patch_digest,evaluator,
                policy_version,contract_version,rationale,findings_json,evidence_json,
                source_revision_id,created_at
            ) VALUES(?,?,'quality',?,?,?,?,?,?,?,?,?,?,?)""", (
                verdict_id, task_id, payload["verdict"], patch_digest, patch_digest,
                "judge", payload["policy_version"], 1, rationale, json.dumps(findings),
                json.dumps(payload["evidence"], sort_keys=True),
                source_revision_id, time.time(),
            ))
            _append_audit(db, task_id, "judge", "gate-verdict-recorded", "gate-verdict",
                          verdict_id, {
                              "gate": "quality", "verdict": payload["verdict"],
                              "revision_digest": patch_digest,
                              "policy_version": payload["policy_version"],
                          })
            db.commit()
            handler._json(202, {
                "verdict_id": verdict_id, "task_id": task_id,
                "gate": "quality", "verdict": payload["verdict"], "replayed": False,
            })
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def audit_records(self):
        task_id = None
        path = self.gateway.urlsplit(self.handler.path).path
        if path.startswith("/api/v1/tasks/") and path.endswith("/audit"):
            task_id = path.removeprefix("/api/v1/tasks/").removesuffix("/audit")
            task_id = self.gateway._validate_assigned_task_id(task_id)
        db = self.gateway._task_db()
        try:
            if task_id:
                rows = db.execute(
                    "SELECT audit_id,task_id,actor,action,object_type,object_id,digest,created_at "
                    "FROM audit_ledger WHERE task_id=? ORDER BY created_at DESC LIMIT 128",
                    (task_id,)).fetchall()
            else:
                rows = db.execute(
                    "SELECT audit_id,task_id,actor,action,object_type,object_id,digest,created_at "
                    "FROM audit_ledger ORDER BY created_at DESC LIMIT 128").fetchall()
            self.handler._json(200, {"audit": [dict(row) for row in rows]})
        finally:
            db.close()

    def _record_spawn_issue(self, db, task_id, repo, issue, payload, token, remote_snapshot=None):
        remote = remote_snapshot or {}
        if remote_snapshot is None:
            try:
                remote = self.gateway._github(
                    "GET", f"/repos/{repo}/issues/{issue}", token=token)
            except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
                remote = {}
        if not isinstance(remote, dict):
            remote = {}
        snapshot = {
            "title": remote.get("title") if isinstance(remote.get("title"), str) else payload.get("issue_title"),
            "body": remote.get("body") if isinstance(remote.get("body"), str) else payload.get("issue_body"),
            "labels": [label.get("name") for label in remote.get("labels", [])
                       if isinstance(label, dict) and isinstance(label.get("name"), str)]
                      if isinstance(remote.get("labels"), list) else payload.get("issue_labels", []),
            "state": remote.get("state") if isinstance(remote.get("state"), str) else payload.get("issue_state"),
            "html_url": remote.get("html_url") if isinstance(remote.get("html_url"), str)
                        else payload.get("issue_url"),
            "ready": payload.get("ready"),
            "ready_at": payload.get("ready_at"),
            "ready_actor": payload.get("ready_actor"),
            "project": payload.get("project"),
        }
        for key, maximum in (("title", 1024), ("body", 65536)):
            if not isinstance(snapshot[key], str):
                snapshot[key] = None
            elif len(snapshot[key]) > maximum:
                snapshot[key] = snapshot[key][:maximum]
        if not isinstance(snapshot["labels"], list):
            snapshot["labels"] = []
        snapshot["labels"] = [label for label in snapshot["labels"]
                              if isinstance(label, str) and len(label) <= 128][:100]
        canonical = json.dumps(snapshot, sort_keys=True, separators=(",", ":"))
        digest = "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()
        event_id = "task-" + task_id
        existing = db.execute("SELECT event_id FROM issue_records WHERE event_id=?", (event_id,)).fetchone()
        if existing:
            if root_task_id(db, task_id) == task_id:
                ensure_task_source_revision(db, task_id, event_id)
            return
        now = time.time()
        db.execute("""INSERT INTO issue_records(
            event_id,task_id,repo,issue,snapshot_digest,snapshot_json,ready_state,
            ready_at,ready_actor,created_at,updated_at
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (
            event_id, task_id, repo, issue, digest, canonical,
            "ready" if snapshot["ready"] is True else "not-ready" if snapshot["ready"] is False else None,
            snapshot["ready_at"], snapshot["ready_actor"], now, now,
        ))
        if root_task_id(db, task_id) == task_id:
            ensure_task_source_revision(db, task_id, event_id, now)
        _append_audit(db, task_id, "issue-gateway", "issue-snapshot-recorded", "issue", event_id, {
            "repo": repo, "issue": issue, "snapshot_digest": digest,
        })

    @staticmethod
    def _insert_task_row(db, task_id, repo, issue, role, assigned, config, *,
                         retry_of=None, retry_key=None, retry_feedback=None):
        now = time.time()
        db.execute("""INSERT INTO tasks(
            task_id,repo,issue,status,payload,role,retry_of,retry_key,config_version,config_hash,
            retry_feedback,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                   (task_id, repo, issue, "queued", json.dumps(assigned, sort_keys=True), role,
                    retry_of, retry_key, config["config_version"], config["config_hash"],
                    retry_feedback, now, now))

    def prepare_project_task(self, item):
        gateway = self.gateway
        db = gateway._task_db()
        try:
            existing = db.execute(
                """SELECT task_id,status FROM tasks
                   WHERE lower(repo)=lower(?) AND issue=? AND retry_of IS NULL""",
                (item.repo, item.issue_number),
            ).fetchone()
            if existing:
                return {"existing_task_id": existing["task_id"], "status": existing["status"]}
        finally:
            db.close()
        gateway._reject_credentials(item.issue_snapshot(),)
        gateway._github_app().policy(item.repo)
        token = gateway._github_app().mint(item.repo)["token"]
        gateway._reject_credentials(item.issue_snapshot(), token)
        role = gateway._validate_repository(item.repo, item.issue_number, token)
        return {"token": token, "role": role}

    def persist_project_task(self, db, item, prepared):
        gateway = self.gateway
        existing = db.execute(
            """SELECT task_id,status FROM tasks
               WHERE lower(repo)=lower(?) AND issue=? AND retry_of IS NULL""",
            (item.repo, item.issue_number),
        ).fetchone()
        if existing:
            return {
                "task_id": existing["task_id"], "status": existing["status"], "replayed": True,
            }
        if (not isinstance(prepared, dict) or prepared.get("role") not in ("coder", "doc")
                or not isinstance(prepared.get("token"), str) or not prepared["token"]):
            raise ReadyReconciliationError("ready-project-admission-unavailable")
        config = gateway.agent_config.active_row(db)
        if config is None:
            raise ReadyReconciliationError("agent-config-unavailable")
        task_id = gateway._validate_assigned_task_id(gateway.uuid.uuid4().hex)
        role = prepared["role"]
        payload = {
            "repo": item.repo,
            "issue_number": item.issue_number,
            "issue_title": item.title,
            "issue_body": item.body,
            "issue_labels": list(item.labels),
            "issue_state": item.state,
            "issue_url": item.html_url,
            "ready": True,
            "project": item.project_metadata(),
        }
        gateway._reject_credentials(payload, prepared["token"])
        assigned = gateway.copy.deepcopy(payload)
        assigned["task_id"] = task_id
        assigned["task_role"] = role
        assigned["repository_auth"] = "github-app"
        self._insert_task_row(db, task_id, item.repo, item.issue_number, role, assigned, config)
        self._record_spawn_issue(
            db, task_id, item.repo, item.issue_number, assigned, prepared["token"],
            remote_snapshot={
                "title": item.title,
                "body": item.body,
                "labels": [{"name": label} for label in item.labels],
                "state": item.state,
                "html_url": item.html_url,
            },
        )
        return {"task_id": task_id, "status": "queued", "replayed": False}

    def poll_ready_project(self):
        gateway = self.gateway
        settings = os.environ
        provider = GitHubProjectsProvider(
            GitHubGraphQLClient(settings.get("GITHUB_PROJECTS_TOKEN", "")),
            settings.get("GITHUB_PROJECT_ID", ""),
            settings.get("GITHUB_PROJECT_STATUS_FIELD_ID", ""),
        )
        reconciler = ReadyReconciler(
            gateway._task_db, self.prepare_project_task, self.persist_project_task)
        result = reconciler.poll(provider)
        if result["admitted"]:
            gateway.ACCEPTED_TASKS.labels(kind="initial").inc(result["admitted"])
        return result

    def reconcile_ready_project(self):
        handler = self.handler
        if handler.authorization_kind not in ("github-actions", "management"):
            handler._json(401, {"error": "github-identity-invalid"})
            return
        handler._json(200, self.poll_ready_project())

    def reconcile_github_webhook(self, delivery):
        """Use a verified notification only as a deduplicated reconciliation signal."""
        claim_token = secrets.token_hex(32)
        db = self.gateway._task_db()
        try:
            state = claim_webhook_delivery(
                db, delivery.delivery_id, delivery.event, delivery.payload_digest,
                claim_token=claim_token)
        finally:
            db.close()
        if state != "claimed":
            return state

        stop_heartbeat = threading.Event()
        ownership_lost = threading.Event()

        def heartbeat():
            while not stop_heartbeat.wait(WEBHOOK_HEARTBEAT_INTERVAL_SECONDS):
                heartbeat_db = None
                try:
                    heartbeat_db = self.gateway._task_db()
                    renewed = renew_webhook_delivery(
                        heartbeat_db, delivery.delivery_id, delivery.payload_digest,
                        claim_token)
                    if not renewed:
                        ownership_lost.set()
                        return
                except Exception:
                    ownership_lost.set()
                    return
                finally:
                    if heartbeat_db is not None:
                        heartbeat_db.close()

        heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
        heartbeat_thread.start()
        try:
            self.poll_ready_project()
        except Exception:
            stop_heartbeat.set()
            heartbeat_thread.join()
            db = self.gateway._task_db()
            try:
                if not ownership_lost.is_set():
                    finish_webhook_delivery(
                        db, delivery.delivery_id, delivery.payload_digest,
                        claim_token, "failed")
            finally:
                db.close()
            raise

        stop_heartbeat.set()
        heartbeat_thread.join()
        if ownership_lost.is_set():
            return "processing"

        db = self.gateway._task_db()
        try:
            completed = finish_webhook_delivery(
                db, delivery.delivery_id, delivery.payload_digest,
                claim_token, "completed")
        finally:
            db.close()
        return "processed" if completed else "processing"

    def _spawn_retry(self, payload, retry_of, retry_key, poll_generation, inherited_role):
        gateway, handler = self.gateway, self.handler
        gateway._reject_credentials(payload, handler.headers.get("Authorization", "").removeprefix("Bearer "))
        nested = payload.get("payload")
        reserved = {"repository_auth", "worker_id", "task_id"}
        if reserved.intersection(payload) or (
                isinstance(nested, dict) and reserved.intersection(nested)):
            raise ValueError("gateway-assignment-required")
        repo, issue = gateway._identity(payload)
        if (not retry_of or inherited_role not in ("coder", "doc")
                or type(poll_generation) is not int or poll_generation < 1):
            raise ValueError("invalid-retry-request")
        policy = gateway._github_app().policy(repo)
        if handler.actions_repo and handler.actions_repo.lower() != policy["repository"].lower():
            raise PermissionError("repository-mismatch")
        if not handler.actions_repo:
            raise PermissionError("repository-mismatch")
        token = gateway._github_app().mint(repo)["token"]
        gateway._reject_credentials(payload, token)
        gateway._validate_repository(repo, issue, token)
        role = inherited_role
        task_id = gateway._validate_assigned_task_id(gateway.uuid.uuid4().hex)
        assigned = gateway.copy.deepcopy(payload)
        assigned.pop("role", None)
        assigned["task_id"], assigned["task_role"], assigned["repository_auth"] = task_id, role, "github-app"
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            project_id = gateway._github_project_id()
            current_poll = db.execute(
                "SELECT generation FROM ready_project_polls WHERE project_id=?",
                (project_id,),
            ).fetchone()
            if current_poll is None or current_poll["generation"] != poll_generation:
                db.commit()
                handler._json(409, {"error": "ready-generation-changed"})
                return
            ready = db.execute("""SELECT 1 FROM ready_project_items
                WHERE project_id=? AND lower(repo)=lower(?) AND issue=?
                  AND readiness='ready' AND poll_generation=? LIMIT 1""",
                               (project_id, repo, issue, poll_generation)).fetchone()
            if not ready:
                db.commit()
                handler._json(409, {"error": "issue-not-ready"})
                return
            cancellation = db.execute("""SELECT cancellation_requests.task_id
                FROM cancellation_requests
                JOIN tasks ON tasks.task_id=cancellation_requests.task_id
                WHERE lower(tasks.repo)=lower(?) AND tasks.issue=?
                  AND cancellation_requests.status='pending' LIMIT 1""",
                                      (repo, issue)).fetchone()
            if cancellation:
                db.commit()
                handler._json(409, {"error": "ready-revocation-pending"})
                return
            parent = db.execute("SELECT * FROM tasks WHERE task_id=?", (retry_of,)).fetchone()
            child = db.execute("SELECT * FROM tasks WHERE retry_of=?", (retry_of,)).fetchone()
            if child:
                db.commit()
                handler._json(202 if child["retry_key"] == retry_key else 409, {
                    "task_id": child["task_id"], "repo": repo, "status": child["status"],
                    "replayed": child["retry_key"] == retry_key,
                    **({} if child["retry_key"] == retry_key else {"error": "retry-already-created"}),
                })
                return
            if not parent or parent["status"] != "failed" or not parent["result"]:
                db.commit()
                handler._json(409, {"error": "retry-requires-failed-task"})
                return
            active = db.execute("""SELECT task_id FROM tasks WHERE lower(repo)=lower(?) AND issue=?
                AND status IN ('queued','running')""", (repo, issue)).fetchone()
            if active:
                db.commit()
                handler._json(409, {"error": "issue-task-active", "task_id": active["task_id"]})
                return
            config = gateway.agent_config.active_row(db)
            if config is None:
                db.rollback()
                handler._json(503, {"error": "agent-config-unavailable"})
                return
            self._insert_task_row(
                db, task_id, repo, issue, role, assigned, config,
                retry_of=retry_of, retry_key=retry_key,
                retry_feedback=parent["retry_feedback"] if parent else None)
            self._record_spawn_issue(db, task_id, repo, issue, assigned, token)
            db.commit()
            gateway.ACCEPTED_TASKS.labels(kind="retry").inc()
            handler._json(202, {"task_id": task_id, "repo": repo, "status": "queued"})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def retry(self, payload):
        _gateway, handler = self.gateway, self.handler
        if (set(payload) != {"retry_key", "poll_generation"}
                or not isinstance(payload["retry_key"], str)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", payload["retry_key"])
                or type(payload["poll_generation"]) is not int or payload["poll_generation"] < 1):
            raise ValueError("invalid-retry-request")
        task_id = self._task_id()
        task = self._task_row(task_id)
        if task is None:
            handler._json(404, {"error": "task-not-found"})
            return
        original = json.loads(task["payload"])
        original.pop("task_id", None)
        original.pop("repository_auth", None)
        if handler.actions_repo and handler.actions_repo.lower() != task["repo"].lower():
            raise PermissionError("repository-mismatch")
        self._spawn_retry(original, retry_of=task_id, retry_key=payload["retry_key"],
                          poll_generation=payload["poll_generation"],
                          inherited_role=task["role"])

    def _broker_claims(self):
        return self.gateway.task_signing.supervisor_authorization(
            self.handler.headers.get("Authorization", ""))

    def reserve(self, payload):
        gateway = self.gateway
        self._broker_claims()
        owner = payload.get("owner")
        maximum = payload.get("max_active_tasks", 2)
        if (set(payload) != {"owner", "max_active_tasks"} or not isinstance(owner, str)
                or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", owner)
                or type(maximum) is not int or not 1 <= maximum <= 2):
            raise ValueError("invalid-reserve-request")
        db = gateway._task_db()
        now = time.time()
        try:
            db.execute("BEGIN IMMEDIATE")
            candidates = db.execute("""SELECT * FROM tasks WHERE status='queued'
                OR (status='running' AND (claimed_at IS NULL OR claimed_at < ?))
                ORDER BY CASE WHEN status='running' THEN 0 ELSE 1 END,rowid""",
                             (now - 900,)).fetchall()
            row = None
            project_id = gateway._github_project_id()
            for candidate in candidates:
                ready = db.execute("""SELECT 1 FROM ready_project_items AS item
                    JOIN ready_project_polls AS poll ON poll.project_id=item.project_id
                    WHERE item.project_id=? AND lower(item.repo)=lower(?) AND item.issue=?
                      AND item.readiness='ready'
                      AND item.poll_generation=poll.generation LIMIT 1""",
                                   (project_id, candidate["repo"], candidate["issue"])).fetchone()
                if not ready:
                    continue
                if candidate["plan"]:
                    plan_set = current_plan_set(db, candidate["task_id"])
                    source = current_source_revision(db, candidate["task_id"])
                    if not plan_set or not plan_set["current"] or not source:
                        continue
                    preflight = _latest_gate_verdict(
                        db, candidate["task_id"], "preflight", plan_set["fingerprint"])
                    if (not preflight or preflight["verdict"] != "ACCEPT"
                            or preflight["plan_set_revision_id"] != plan_set["plan_set_revision_id"]
                            or preflight["source_revision_id"] != source["source_revision_id"]):
                        continue
                row = candidate
                break
            if row is None:
                db.commit()
                self.handler._json(204, {})
                return
            active = db.execute("SELECT COUNT(*) FROM tasks WHERE status='running'").fetchone()[0]
            if active - int(row["status"] == "running") >= maximum:
                db.commit()
                self.handler._json(204, {})
                return
            attempt = row["attempts"] + (1 if row["status"] == "queued" else 0)
            db.execute("""UPDATE tasks SET status='running',attempts=?,claim_owner=?,claimed_at=?,
                result=NULL,job=NULL,signing_envelope=NULL,signing_envelope_hash=NULL,
                signing_jti=NULL,capability_expires_at=NULL,job_ack=NULL,
                worker_endpoint_index=NULL,updated_at=? WHERE task_id=?""",
                       (attempt, owner, now, now, row["task_id"]))
            append_event(db, row["task_id"], attempt, "supervisor", "claim", "started")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (row["task_id"],)).fetchone()
            db.commit()
            self.handler._json(200, {"task": self._public_broker_task(task), "owner": owner})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _public_broker_task(task):
        return {
            "task_id": task["task_id"], "repo": task["repo"], "issue": task["issue"],
            "status": task["status"], "payload": task["payload"], "result": task["result"],
            "job": task["job"], "role": task["role"], "attempts": task["attempts"],
            "claim_owner": task["claim_owner"], "config_version": task["config_version"],
            "config_hash": task["config_hash"], "plan": task["plan"],
            "retry_feedback": task["retry_feedback"], "pr_url": task["pr_url"],
            "judge_review": task["judge_review"], "signing_envelope": task["signing_envelope"],
            "job_ack": task["job_ack"],
        }

    def seal(self, payload):
        self._broker_claims()
        if set(payload) != {"task_id", "owner", "attempt", "envelope"}:
            raise ValueError("invalid-seal-request")
        task_id = self.gateway._validate_assigned_task_id(payload["task_id"])
        token = payload["envelope"]
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task or task["status"] != "running" or task["claim_owner"] != payload["owner"] or task["attempts"] != payload["attempt"]:
                db.rollback()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            claims = self.gateway.task_signing.verify(token, "task-capability", task=task, attempt=task["attempts"])
            digest = self.gateway.task_signing.envelope_hash(token)
            if task["signing_envelope_hash"]:
                replay = digest == task["signing_envelope_hash"]
                db.commit()
                self.handler._json(200 if replay else 409, {
                    "task_id": task_id, "sealed": replay, **({} if replay else {"error": "seal-conflict"})})
                return
            db.execute("""UPDATE tasks SET signing_envelope=?,signing_envelope_hash=?,
                signing_jti=?,capability_expires_at=?,updated_at=? WHERE task_id=?""",
                       (token, digest, claims["jti"], claims["exp"], time.time(), task_id))
            db.commit()
            self.handler._json(200, {"task_id": task_id, "sealed": True, "envelope": token})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def jobstart(self, payload):
        self._broker_claims()
        required = {"task_id", "owner", "attempt", "job"}
        if (set(payload) != required or not isinstance(payload["job"], dict)
                or set(payload["job"]) != {"name"}
                or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9.]{0,61}[a-z0-9])?",
                                    payload["job"]["name"])):
            raise ValueError("invalid-jobstart")
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (payload["task_id"],)).fetchone()
            if (not task or task["status"] != "running"
                    or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"]
                    or not task["signing_envelope"]):
                db.rollback()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            ready_item = _ready_project_row(db, self.gateway, task)
            if not ready_item or ready_item["readiness"] != "ready":
                db.rollback()
                self.handler._json(409, {"error": "issue-not-ready"})
                return
            canonical = json.dumps(payload["job"], sort_keys=True)
            if task["job"]:
                replay = task["job"] == canonical
                db.commit()
                self.handler._json(200 if replay else 409, {
                    "task_id": task["task_id"], "replayed": replay,
                    **({} if replay else {"error": "jobstart-conflict"}),
                })
                return
            db.execute("UPDATE tasks SET job=?,updated_at=? WHERE task_id=?",
                       (canonical, time.time(), task["task_id"]))
            _append_audit(
                db, task["task_id"], "supervisor", "worker-job-reserved",
                "worker-job", payload["job"]["name"],
                {"attempt": payload["attempt"], "name": payload["job"]["name"]},
            )
            db.commit()
            self.handler._json(200, {"task_id": task["task_id"], "reserved": True})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def joback(self, payload):
        self._broker_claims()
        required = {"task_id", "owner", "attempt", "job"}
        if set(payload) != required or not isinstance(payload["job"], dict) or set(payload["job"]) != {"name"}:
            raise ValueError("invalid-joback")
        if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9.]{0,61}[a-z0-9])?", payload["job"]["name"]):
            raise ValueError("invalid-joback")
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (payload["task_id"],)).fetchone()
            if (not task or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"] or not task["signing_envelope"]):
                db.rollback()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            canonical = json.dumps(payload["job"], sort_keys=True)
            if task["job"] and task["job"] != canonical:
                db.rollback()
                self.handler._json(409, {"error": "joback-conflict"})
                return
            if task["status"] != "running":
                cancellation = db.execute("""SELECT 1 FROM cancellation_requests
                    WHERE task_id=? AND attempt=? AND reason='ready-revoked'""",
                                          (task["task_id"], task["attempts"])).fetchone()
                if task["status"] != "failed" or not cancellation:
                    db.rollback()
                    self.handler._json(409, {"error": "task-claim-lost"})
                    return
                name = payload["job"]["name"]
                now = time.time()
                db.execute("""INSERT INTO cancellation_requests(
                    task_id,attempt,job_name,reason,status,created_at,updated_at
                ) VALUES(?,?,?,'ready-revoked','pending',?,?)
                ON CONFLICT(task_id,attempt) DO UPDATE SET
                    job_name=excluded.job_name,status='pending',outcome=NULL,last_error=NULL,
                    updated_at=excluded.updated_at""",
                           (task["task_id"], task["attempts"], name, now, now))
                db.execute("UPDATE tasks SET job=?,job_ack=?,updated_at=? WHERE task_id=?",
                           (canonical, canonical, now, task["task_id"]))
                db.commit()
                self.handler._json(202, {"task_id": task["task_id"], "cancellation_pending": True})
                return
            if task["job_ack"]:
                replay = task["job_ack"] == canonical
                db.commit()
                self.handler._json(200 if replay else 409, {
                    "task_id": task["task_id"], "replayed": replay,
                    **({} if replay else {"error": "joback-conflict"})})
                return
            db.execute("UPDATE tasks SET job=?,job_ack=?,updated_at=? WHERE task_id=?",
                       (canonical, canonical, time.time(), task["task_id"]))
            append_event(db, task["task_id"], task["attempts"], "supervisor", "dispatch", "dispatched")
            db.commit()
            self.handler._json(200, {"task_id": task["task_id"], "job": payload["job"]})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def broker_state(self):
        self._broker_claims()
        task_id = self.gateway.urlsplit(self.handler.path).path.split("/")[-2]
        db = self.gateway._task_db()
        try:
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                self.handler._json(404, {"error": "task-not-found"})
                return
            ready_item = _ready_project_row(db, self.gateway, task)
            source_revision = current_source_revision(db, task_id)
            plan_set = current_plan_set(db, task_id)
            gates = db.execute("""SELECT gate,verdict,revision_digest,patch_digest,
                    evaluator,policy_version,contract_version,plan_set_revision_id,
                    source_revision_id,created_at FROM gate_verdicts
                WHERE task_id=? ORDER BY created_at DESC,rowid DESC LIMIT 16""",
                               (task_id,)).fetchall()
            self.handler._json(200, {
                **self._public_broker_task(task),
                "ready_reconciliation": dict(ready_item) if ready_item else None,
                "source_revision_id": (
                    source_revision["source_revision_id"] if source_revision else None),
                "plan_set_revision_id": (
                    plan_set["plan_set_revision_id"] if plan_set else None),
                "plan_set_digest": plan_set["fingerprint"] if plan_set else None,
                "plan_set_current": plan_set["current"] if plan_set else False,
                "gate_verdicts": [dict(row) for row in gates],
            })
        finally:
            db.close()

    def pending_cancellations(self):
        self._broker_claims()
        db = self.gateway._task_db()
        try:
            rows = db.execute("""SELECT task_id,attempt,job_name,reason,updated_at
                FROM cancellation_requests WHERE status='pending'
                ORDER BY created_at,task_id,attempt LIMIT 100""").fetchall()
            self.handler._json(200, {"cancellations": [dict(row) for row in rows]})
        finally:
            db.close()

    def record_cancellation_result(self, payload):
        self._broker_claims()
        required = {"task_id", "attempt", "job_name", "outcome", "error"}
        if (set(payload) != required
                or not isinstance(payload["task_id"], str)
                or not re.fullmatch(r"[0-9a-f]{32}", payload["task_id"])
                or type(payload["attempt"]) is not int or payload["attempt"] < 1
                or (payload["job_name"] is not None
                    and not re.fullmatch(r"[a-z0-9](?:[-a-z0-9.]{0,61}[a-z0-9])?",
                                         payload["job_name"]))
                or payload["outcome"] not in ("quiescent", "pending", "failed")
                or (payload["error"] is not None
                    and (not isinstance(payload["error"], str)
                         or not re.fullmatch(r"[a-z0-9-]{1,128}", payload["error"])))):
            raise ValueError("invalid-cancellation-result")
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("""SELECT * FROM cancellation_requests
                WHERE task_id=? AND attempt=?""",
                             (payload["task_id"], payload["attempt"])).fetchone()
            if row is None or row["job_name"] != payload["job_name"]:
                db.rollback()
                self.handler._json(409, {"error": "cancellation-request-conflict"})
                return
            if row["status"] == "completed":
                replay = payload["outcome"] == row["outcome"]
                db.commit()
                self.handler._json(200 if replay else 409, {
                    "task_id": payload["task_id"], "replayed": replay,
                    **({} if replay else {"error": "cancellation-result-conflict"}),
                })
                return
            now = time.time()
            if payload["outcome"] == "quiescent" and row["job_name"]:
                task = db.execute(
                    "SELECT job_ack,claimed_at FROM tasks WHERE task_id=?",
                    (payload["task_id"],),
                ).fetchone()
                if (task and not task["job_ack"] and task["claimed_at"]
                        and now - task["claimed_at"] < 900):
                    db.execute("""UPDATE cancellation_requests SET last_error=?,
                        updated_at=? WHERE task_id=? AND attempt=?""",
                               ("worker-job-dispatch-unconfirmed", now,
                                payload["task_id"], payload["attempt"]))
                    db.commit()
                    self.handler._json(200, {
                        "task_id": payload["task_id"], "completed": False,
                    })
                    return
            completed = payload["outcome"] == "quiescent"
            db.execute("""UPDATE cancellation_requests SET status=?,outcome=?,last_error=?,updated_at=?
                WHERE task_id=? AND attempt=?""", (
                "completed" if completed else "pending",
                payload["outcome"] if completed else None,
                payload["error"] or ("worker-not-quiescent" if payload["outcome"] == "pending" else None),
                now, payload["task_id"], payload["attempt"],
            ))
            if completed:
                _append_audit(
                    db, payload["task_id"], "supervisor", "ready-revocation-enforced",
                    "cancellation-request", f"{payload['task_id']}:{payload['attempt']}",
                    {"outcome": payload["outcome"], "job_name": payload["job_name"]},
                )
            db.commit()
            self.handler._json(200, {
                "task_id": payload["task_id"], "completed": completed,
            })
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def authorize_publication(self, payload):
        self._broker_claims()
        task_id = self.gateway.urlsplit(self.handler.path).path.split("/")[-2]
        if (set(payload) != {"owner", "attempt"}
                or not isinstance(payload["owner"], str)
                or type(payload["attempt"]) is not int):
            raise ValueError("invalid-publication-authorization")
        db = self.gateway._task_db()
        try:
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if (not task or task["status"] != "running"
                    or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"]):
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            ready_item = _ready_project_row(db, self.gateway, task)
            if not ready_item or ready_item["readiness"] != "ready":
                self.handler._json(409, {"error": "issue-not-ready"})
                return
            if not _quality_gate_accepted(db, task):
                self.handler._json(409, {"error": "quality-verdict-required"})
                return
            self.handler._json(200, {"task_id": task_id, "authorized": True})
        finally:
            db.close()

    def broker_transition(self, payload):
        self._broker_claims()
        task_id = self.gateway.urlsplit(self.handler.path).path.split("/")[-2]
        owner, attempt = payload.get("owner"), payload.get("attempt")
        updates = payload.get("updates", {})
        allowed = {"plan", "retry_feedback", "pr_url", "judge_review", "claim_renewed"}
        if not isinstance(updates, dict) or set(updates) - allowed or set(payload) - {
                "owner", "attempt", "updates", "event", "requeue"}:
            raise ValueError("invalid-broker-transition")
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if (not task or task["status"] != "running" or task["claim_owner"] != owner
                    or task["attempts"] != attempt):
                db.rollback()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            if "claim_renewed" in updates:
                db.execute("UPDATE tasks SET claimed_at=?,updated_at=? WHERE task_id=?",
                           (time.time(), time.time(), task_id))
            for column in ("plan", "retry_feedback", "pr_url", "judge_review"):
                if column in updates:
                    value = updates[column]
                    if (column == "pr_url" and value is not None
                            and not _quality_gate_accepted(db, task)):
                        db.rollback()
                        self.handler._json(409, {"error": "quality-verdict-required"})
                        return
                    if column == "plan":
                        if not isinstance(value, str) or not value.strip() or len(value) > 8000:
                            raise ValueError("invalid-plan")
                        self.gateway._reject_credentials({"plan": value})
                        if task["plan"] and task["plan"] != value:
                            previous = db.execute("""SELECT source_revision_id
                                FROM task_plan_entries WHERE task_id=?
                                ORDER BY revision DESC LIMIT 1""", (task_id,)).fetchone()
                            source = current_source_revision(db, task_id)
                            if (not source or not previous
                                    or previous["source_revision_id"] == source["source_revision_id"]):
                                db.rollback()
                                self.handler._json(409, {"error": "plan-revision-immutable"})
                                return
                        record_task_plan(db, task_id, value)
                    if column == "retry_feedback" and value is not None:
                        value = json.dumps(value, sort_keys=True) if isinstance(value, dict) else str(value)
                    db.execute(f"UPDATE tasks SET {column}=?,updated_at=? WHERE task_id=?",
                               (value, time.time(), task_id))
            event = payload.get("event")
            if event:
                if not isinstance(event, dict):
                    raise ValueError("invalid-event")
                append_event(db, task_id, attempt, event.get("actor"), event.get("action"),
                             event.get("outcome"), reason=event.get("reason"),
                             validation_status=event.get("validation_status"), score=event.get("score"),
                             review_topics=event.get("review_topics", []),
                             failure_details=event.get("failure_details"))
            if payload.get("requeue") is True:
                db.execute("""UPDATE tasks SET status='queued',result=NULL,job=NULL,claim_owner=NULL,
                    claimed_at=NULL,signing_envelope=NULL,signing_envelope_hash=NULL,signing_jti=NULL,
                    capability_expires_at=NULL,job_ack=NULL,updated_at=? WHERE task_id=?""",
                           (time.time(), task_id))
            db.commit()
            self.handler._json(200, {"task_id": task_id, "updated": True})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def supervisor_repository_broker(self, payload):
        self._broker_claims()
        task_id = self.gateway.urlsplit(self.handler.path).path.split("/")[-2]
        if (set(payload) != {"owner", "attempt", "purpose"}
                or payload["purpose"] not in ("read", "publish")):
            raise ValueError("invalid-supervisor-broker-request")
        db = self.gateway._task_db()
        try:
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if (not task or task["status"] != "running"
                    or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"]):
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            if payload["purpose"] == "publish":
                ready_item = _ready_project_row(db, self.gateway, task)
                if not ready_item or ready_item["readiness"] != "ready":
                    self.handler._json(409, {"error": "issue-not-ready"})
                    return
            if payload["purpose"] == "publish" and not _quality_gate_accepted(db, task):
                self.handler._json(409, {"error": "quality-verdict-required"})
                return
            self.handler._json(200, self.gateway._github_app().mint(
                task["repo"], write=payload["purpose"] == "publish"))
        finally:
            db.close()

    def capability_task(self):
        token = self.handler.headers.get("Authorization", "")
        if not token.startswith("Bearer "):
            raise self.gateway.task_signing.SigningError("task-capability-required")
        envelope = token[7:]
        task_id = self._task_id()
        db = self.gateway._task_db()
        try:
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if (not task or task["status"] != "running" or not task["signing_envelope_hash"]
                    or self.gateway.task_signing.envelope_hash(envelope) != task["signing_envelope_hash"]
                    or envelope != task["signing_envelope"]):
                raise self.gateway.task_signing.SigningError("task-capability-mismatch")
            self.gateway.task_signing.verify(envelope, "task-capability",
                                              task=task, attempt=task["attempts"])
            return task
        finally:
            db.close()

    def credentials(self, payload):
        if payload:
            raise ValueError("credential-request-invalid")
        task = self.capability_task()
        self.handler._json(200, self.gateway._github_app().mint(task["repo"]))

    def result(self, payload):
        gateway, handler = self.gateway, self.handler
        task_id = self._task_id()
        task = self.capability_task()
        gateway._reject_credentials(payload)
        repo, issue = gateway._identity(payload)
        if payload.get("task_id") != task_id or repo.lower() != task["repo"].lower() or issue != task["issue"]:
            raise ValueError("result-identity-mismatch")
        if payload.get("status") not in ("candidate", "candidate_failed"):
            raise ValueError("candidate-status-required")
        if type(payload.get("attempt")) is not int or payload["attempt"] != task["attempts"]:
            handler._json(409, {"error": "task-attempt-mismatch"})
            return
        if payload["status"] == "candidate" and (payload.get("error") or not payload.get("patch")):
            raise ValueError("empty-candidate")
        clean = gateway.copy.deepcopy(payload)
        details = safe_failure_details(clean.get("failure_details"))
        if details:
            clean["failure_details"] = details
        else:
            clean.pop("failure_details", None)
        rejections = safe_edit_rejections(clean.get("edit_rejections"))
        if rejections:
            clean["edit_rejections"] = rejections
        else:
            clean.pop("edit_rejections", None)
        serialized = json.dumps(clean, sort_keys=True)
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not current or current["signing_envelope"] != self.handler.headers["Authorization"][7:]:
                db.rollback()
                handler._json(409, {"error": "task-claim-lost"})
                return
            if current["status"] in ("completed", "failed"):
                replay = current["result"] == serialized
                db.commit()
                handler._json(200 if replay else 409, {
                    "task_id": task_id, "status": clean["status"], "replayed": replay,
                    **({} if replay else {"error": "terminal-result-conflict"})})
                return
            if current["result"]:
                replay = current["result"] == serialized
                db.commit()
                handler._json(200 if replay else 409, {
                    "task_id": task_id, "status": clean["status"], "replayed": replay,
                    **({} if replay else {"error": "result-conflict"})})
                return
            validation = clean.get("validation") if isinstance(clean.get("validation"), dict) else {}
            db.execute("UPDATE tasks SET result=?,updated_at=? WHERE task_id=?", (serialized, time.time(), task_id))
            append_event(db, task_id, task["attempts"], "worker", "candidate",
                         "failed" if clean["status"] == "candidate_failed" else "returned",
                         reason=str(clean.get("error", "")).split(":", 1)[0],
                         validation_status=validation.get("status"),
                         failure_details=clean.get("failure_details"))
            db.commit()
            handler._json(200, {"task_id": task_id, "status": clean["status"]})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def supervisor_result(self, payload):
        self._broker_claims()
        self.gateway._reject_credentials(payload)
        task_id = self.gateway.urlsplit(self.handler.path).path.rsplit("/", 1)[-1]
        owner, attempt = payload.pop("claim_owner", None), payload.pop("attempt", None)
        if payload.get("task_id") != task_id or payload.get("status") not in ("completed", "failed"):
            raise ValueError("invalid-supervisor-result")
        if payload["status"] == "completed" and not re.fullmatch(
                r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[1-9][0-9]*",
                payload.get("pr_url", ""), re.IGNORECASE):
            raise ValueError("human-review-pr-required")
        serialized = json.dumps(payload, sort_keys=True)
        db = self.gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task:
                db.commit()
                self.handler._json(404, {"error": "task-not-found"})
                return
            if task["status"] in ("completed", "failed"):
                replay = task["result"] == serialized
                db.commit()
                self.handler._json(200 if replay else 409, {
                    "task_id": task_id, "status": payload["status"], "replayed": replay,
                    **({} if replay else {"error": "terminal-result-conflict"})})
                return
            if (task["status"] != "running" or task["claim_owner"] != owner
                    or task["attempts"] != attempt or task["pr_url"] != payload.get("pr_url")):
                db.commit()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            if payload["status"] == "completed" and not _quality_gate_accepted(db, task):
                db.rollback()
                self.handler._json(409, {"error": "quality-verdict-required"})
                return
            db.execute("""UPDATE tasks SET status=?,result=?,claim_owner=NULL,claimed_at=NULL,
                updated_at=? WHERE task_id=?""",
                       (payload["status"], serialized, time.time(), task_id))
            append_event(db, task_id, attempt, "supervisor", "task", payload["status"])
            db.commit()
            self.handler._json(200, {"task_id": task_id, "status": payload["status"]})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
