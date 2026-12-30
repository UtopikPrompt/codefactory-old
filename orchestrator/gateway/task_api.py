"""Gateway v3 task intake, broker, replay, and atomic result operations."""

import hashlib
import json
import re
import time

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
    "human-feedback-revision",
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
    feedback = None
    try:
        stored = json.loads(task["retry_feedback"] or "null")
    except (ValueError, TypeError):
        stored = None
    if (isinstance(stored, dict) and stored.get("stage") in ("supervisor", "worker", "judge")
            and type(stored.get("attempt")) is int and 1 <= stored["attempt"] <= 8):
        topics = stored.get("review_topics")
        feedback = {
            "stage": stored["stage"], "attempt": stored["attempt"],
            "review_topics": [topic for topic in EVENT_TOPICS
                              if isinstance(topics, list) and topic in topics],
        }
    return {"plan_recorded": bool(task["plan"]), "latest_feedback": feedback}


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
            gates = db.execute(
                "SELECT gate,verdict,revision_digest,patch_digest,evaluator,policy_version,"
                "rationale,findings_json,evidence_json,created_at "
                "FROM gate_verdicts WHERE task_id=? ORDER BY created_at DESC LIMIT 16",
                (task["task_id"],)).fetchall()
            feedback = db.execute(
                "SELECT feedback_id,provider_event_id,kind,disposition,summary_digest,pr_url,created_at "
                "FROM feedback_records WHERE task_id=? ORDER BY created_at DESC LIMIT 16",
                (task["task_id"],)).fetchall()
            handler._json(200, {
                "task_id": task["task_id"], "repo": task["repo"], "issue_number": task["issue"],
                "status": task["status"], "result": json.loads(task["result"]) if task["result"] else None,
                "role": task["role"], "retry_of": task["retry_of"], "attempts": task["attempts"],
                "config_version": task["config_version"], "config_hash": task["config_hash"],
                "retry_task_id": next((r[0] for r in db.execute(
                    "SELECT task_id FROM tasks WHERE retry_of=?", (task["task_id"],))), None),
                "job": json.loads(task["job"]) if task["job"] else None,
                "coordination": coordination_summary(task),
                "events": operational_events(db, task["task_id"]),
                "issue_record": dict(issue_record) if issue_record else None,
                "gate_verdicts": [dict(row) for row in gates],
                "feedback": [dict(row) for row in feedback],
            })
        except PermissionError:
            handler._json(403, {"error": "repository-mismatch"})
        finally:
            db.close()

    def issue_snapshot(self, payload):
        gateway, handler = self.gateway, self.handler
        required = {"event_id", "repo", "issue_number", "snapshot"}
        if set(payload) - required or not required.issubset(payload):
            raise ValueError("invalid-issue-snapshot")
        event_id = payload["event_id"]
        repo = payload["repo"]
        issue = payload["issue_number"]
        snapshot = payload["snapshot"]
        if (not isinstance(event_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", event_id)
                or not isinstance(repo, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo)
                or type(issue) is not int or issue <= 0 or not isinstance(snapshot, dict)):
            raise ValueError("invalid-issue-snapshot")
        allowed = {"title", "body", "labels", "state", "html_url", "attachments", "ready",
                   "ready_at", "ready_actor", "project"}
        if set(snapshot) - allowed:
            raise ValueError("invalid-issue-snapshot")
        title = snapshot.get("title")
        body = snapshot.get("body")
        html_url = snapshot.get("html_url")
        if ((title is not None and (not isinstance(title, str) or len(title) > 1024))
                or (body is not None and (not isinstance(body, str) or len(body) > 65536))
                or (html_url is not None and (not isinstance(html_url, str)
                    or not re.fullmatch(r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/issues/[1-9][0-9]*",
                                        html_url, re.IGNORECASE)))
                or snapshot.get("ready") not in (None, True, False)):
            raise ValueError("invalid-issue-snapshot")
        labels = snapshot.get("labels")
        if labels is not None:
            if not isinstance(labels, list) or len(labels) > 100:
                raise ValueError("invalid-issue-snapshot")
            labels = [label for label in labels if isinstance(label, str) and len(label) <= 128][:100]
        attachments = snapshot.get("attachments")
        if attachments is not None:
            if not isinstance(attachments, list) or len(attachments) > 100:
                raise ValueError("invalid-issue-snapshot")
            attachments = [item for item in attachments if isinstance(item, dict)][:100]
        project = snapshot.get("project")
        if project is not None and not isinstance(project, dict):
            raise ValueError("invalid-issue-snapshot")
        ready_at = snapshot.get("ready_at")
        ready_actor = snapshot.get("ready_actor")
        if ((ready_at is not None and (not isinstance(ready_at, str) or len(ready_at) > 128))
                or (ready_actor is not None and (not isinstance(ready_actor, str) or len(ready_actor) > 256))):
            raise ValueError("invalid-issue-snapshot")
        normalized = {
            "title": title, "body": body, "labels": labels or [], "state": snapshot.get("state"),
            "html_url": html_url, "attachments": attachments or [],
            "ready": snapshot.get("ready"), "ready_at": ready_at, "ready_actor": ready_actor,
            "project": project,
        }
        if not isinstance(normalized["state"], (str, type(None))) or (
                isinstance(normalized["state"], str) and len(normalized["state"]) > 64):
            raise ValueError("invalid-issue-snapshot")
        canonical = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
        digest = "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM issue_records WHERE event_id=?", (event_id,)).fetchone()
            if existing:
                replay = (existing["repo"].lower() == repo.lower()
                          and existing["issue"] == issue and existing["snapshot_digest"] == digest)
                db.commit()
                handler._json(200 if replay else 409, {
                    "event_id": event_id, "snapshot_digest": digest, "replayed": replay,
                    **({} if replay else {"error": "issue-snapshot-conflict"}),
                })
                return
            now = time.time()
            db.execute("""INSERT INTO issue_records(
                event_id,task_id,repo,issue,snapshot_digest,snapshot_json,ready_state,
                ready_at,ready_actor,created_at,updated_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (
                event_id, None, repo, issue, digest, canonical,
                "ready" if snapshot.get("ready") is True else "not-ready" if snapshot.get("ready") is False else None,
                ready_at, ready_actor, now, now,
            ))
            _append_audit(db, None, "issue-manager", "snapshot-recorded", "issue", event_id, {
                "repo": repo, "issue": issue, "snapshot_digest": digest,
            })
            db.commit()
            handler._json(202, {"event_id": event_id, "snapshot_digest": digest, "replayed": False})
        except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
            db.rollback()
            raise
        finally:
            db.close()

    def gate_verdict(self, payload):
        gateway, handler = self.gateway, self.handler
        task_id = self._task_id(prefix="/api/v1/tasks/")
        gate = gateway.urlsplit(handler.path).path.rsplit("/", 1)[-1]
        if gate not in ("preflight", "quality"):
            raise ValueError("invalid-gate")
        required = {"verdict", "revision_digest", "evaluator", "policy_version", "rationale",
                    "findings", "evidence"}
        if set(payload) - required or not required.issubset(payload):
            raise ValueError("invalid-gate-verdict")
        verdict = payload["verdict"]
        allowed = {"preflight": {"ACCEPT", "REVISE", "BLOCK"},
                   "quality": {"PASS", "REVISE", "BLOCK"}}[gate]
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
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task:
                db.rollback()
                handler._json(404, {"error": "task-not-found"})
                return
            patch_digest = None
            if gate == "preflight":
                plan = task["plan"]
                if not plan:
                    db.rollback()
                    handler._json(409, {"error": "gate-revision-unavailable"})
                    return
                expected = "sha256:" + hashlib.sha256(plan.encode()).hexdigest()
                if revision_digest != expected:
                    db.rollback()
                    handler._json(409, {"error": "gate-revision-mismatch"})
                    return
            else:
                candidate = json.loads(task["result"] or "{}")
                patch = candidate.get("patch")
                validation = candidate.get("validation")
                if not isinstance(patch, str) or not patch:
                    db.rollback()
                    handler._json(409, {"error": "gate-patch-unavailable"})
                    return
                patch_digest = "sha256:" + hashlib.sha256(patch.encode()).hexdigest()
                if revision_digest != patch_digest:
                    db.rollback()
                    handler._json(409, {"error": "gate-revision-mismatch"})
                    return
                if not isinstance(validation, dict) or validation.get("status") != "passed":
                    db.rollback()
                    handler._json(409, {"error": "gate-evidence-not-passed"})
                    return
            canonical = json.dumps({
                "gate": gate, "verdict": verdict, "revision_digest": revision_digest,
                "patch_digest": patch_digest, "evaluator": evaluator,
                "policy_version": policy_version, "rationale": rationale,
                "findings": findings, "evidence": evidence,
            }, sort_keys=True, separators=(",", ":"))
            verdict_id = "v-" + hashlib.sha256((task_id + "|" + canonical).encode()).hexdigest()[:32]
            existing = db.execute("SELECT * FROM gate_verdicts WHERE verdict_id=?", (verdict_id,)).fetchone()
            if existing:
                db.commit()
                handler._json(200, {"verdict_id": verdict_id, "task_id": task_id,
                                    "gate": gate, "verdict": verdict, "replayed": True})
                return
            db.execute("""INSERT INTO gate_verdicts(
                verdict_id,task_id,gate,verdict,revision_digest,patch_digest,evaluator,
                policy_version,rationale,findings_json,evidence_json,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""", (
                verdict_id, task_id, gate, verdict, revision_digest, patch_digest, evaluator,
                policy_version, rationale, json.dumps(findings, sort_keys=True),
                json.dumps(evidence, sort_keys=True), time.time(),
            ))
            _append_audit(db, task_id, evaluator, "gate-verdict-recorded", "gate-verdict",
                          verdict_id, {"gate": gate, "verdict": verdict,
                                       "revision_digest": revision_digest,
                                       "patch_digest": patch_digest,
                                       "policy_version": policy_version})
            db.commit()
            handler._json(202, {"verdict_id": verdict_id, "task_id": task_id,
                                "gate": gate, "verdict": verdict, "replayed": False})
        except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
            db.rollback()
            raise
        finally:
            db.close()

    def feedback_record(self, payload):
        gateway, handler = self.gateway, self.handler
        task_id = self._task_id(prefix="/api/v1/tasks/")
        required = {"provider_event_id", "kind", "disposition", "summary"}
        if set(payload) - required - {"pr_url"} or not required.issubset(payload):
            raise ValueError("invalid-feedback")
        event_id = payload["provider_event_id"]
        kind = payload["kind"]
        disposition = payload["disposition"]
        summary = _safe_summary(payload["summary"], 2000)
        pr_url = payload.get("pr_url")
        if (not isinstance(event_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", event_id)
                or kind not in ("comment", "review", "question")
                or disposition not in ("in_scope", "out_of_scope", "answer_only")
                or summary is None
                or (pr_url is not None and (not isinstance(pr_url, str)
                    or not re.fullmatch(r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[1-9][0-9]*",
                                        pr_url, re.IGNORECASE)))):
            raise ValueError("invalid-feedback")
        digest = "sha256:" + hashlib.sha256(summary.encode()).hexdigest()
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            task = db.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if not task:
                db.rollback()
                handler._json(404, {"error": "task-not-found"})
                return
            existing = db.execute(
                "SELECT * FROM feedback_records WHERE task_id=? AND provider_event_id=?",
                (task_id, event_id)).fetchone()
            if existing:
                replay = (existing["kind"] == kind and existing["disposition"] == disposition
                          and existing["summary_digest"] == digest
                          and existing["pr_url"] == pr_url)
                db.commit()
                handler._json(200 if replay else 409, {
                    "feedback_id": existing["feedback_id"], "replayed": replay,
                    **({} if replay else {"error": "feedback-conflict"}),
                })
                return
            feedback_id = "f-" + hashlib.sha256((task_id + "|" + event_id).encode()).hexdigest()[:32]
            db.execute("""INSERT INTO feedback_records(
                feedback_id,task_id,provider_event_id,kind,disposition,summary,summary_digest,pr_url,created_at
            ) VALUES(?,?,?,?,?,?,?,?,?)""", (
                feedback_id, task_id, event_id, kind, disposition, summary, digest, pr_url, time.time(),
            ))
            if disposition == "in_scope":
                feedback = json.dumps({
                    "stage": "supervisor", "attempt": max(1, min(8, task["attempts"])),
                    "reason": "human-feedback-revision",
                    "review_topics": [],
                }, sort_keys=True)
                db.execute("UPDATE tasks SET retry_feedback=?,updated_at=? WHERE task_id=?",
                           (feedback, time.time(), task_id))
            _append_audit(db, task_id, "issue-or-pr-human", "feedback-recorded", "feedback",
                          feedback_id, {"provider_event_id": event_id, "kind": kind,
                                        "disposition": disposition, "summary_digest": digest,
                                        "pr_url": pr_url})
            db.commit()
            handler._json(202, {"feedback_id": feedback_id, "task_id": task_id,
                                "disposition": disposition, "replayed": False})
        except (OSError, RuntimeError, ValueError, TypeError, AttributeError, KeyError):
            db.rollback()
            raise
        finally:
            db.close()

    def register_module(self, payload):
        gateway, handler = self.gateway, self.handler
        required = {"name", "api_version", "status", "config_digest", "owner"}
        if set(payload) - required or not required.issubset(payload):
            raise ValueError("invalid-module-registration")
        name = payload["name"]
        api_version = payload["api_version"]
        status = payload["status"]
        config_digest = payload["config_digest"]
        owner = payload["owner"]
        if (not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,63}", name)
                or not isinstance(api_version, str) or not re.fullmatch(r"[A-Za-z0-9._:+/-]{1,128}", api_version)
                or status not in ("active", "disabled", "blocked")
                or not isinstance(config_digest, str) or not DIGEST.fullmatch(config_digest)
                or not isinstance(owner, str) or not re.fullmatch(r"[A-Za-z0-9._:@/-]{1,128}", owner)):
            raise ValueError("invalid-module-registration")
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            existing = db.execute("SELECT * FROM module_registry WHERE module_name=?", (name,)).fetchone()
            if existing:
                replay = (existing["api_version"] == api_version
                          and existing["status"] == status
                          and existing["config_digest"] == config_digest
                          and existing["owner"] == owner)
                if replay:
                    db.commit()
                    handler._json(200, {"name": name, "replayed": True})
                    return
                db.execute("""UPDATE module_registry SET api_version=?,status=?,config_digest=?,
                    owner=?,updated_at=? WHERE module_name=?""",
                           (api_version, status, config_digest, owner, now, name))
                _append_audit(db, None, owner, "module-registration-updated", "module", name, {
                    "api_version": api_version, "status": status, "config_digest": config_digest,
                })
                db.commit()
                handler._json(200, {"name": name, "api_version": api_version,
                                    "status": status, "replayed": False})
                return
            db.execute("""INSERT INTO module_registry(
                module_name,api_version,status,config_digest,owner,created_at,updated_at
            ) VALUES(?,?,?,?,?,?,?)""", (name, api_version, status, config_digest, owner, now, now))
            _append_audit(db, None, owner, "module-registered", "module", name, {
                "api_version": api_version, "status": status, "config_digest": config_digest,
            })
            db.commit()
            handler._json(202, {"name": name, "api_version": api_version,
                                "status": status, "replayed": False})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def list_modules(self):
        db = self.gateway._task_db()
        try:
            rows = db.execute(
                "SELECT module_name,api_version,status,config_digest,owner,created_at,updated_at "
                "FROM module_registry ORDER BY module_name").fetchall()
            self.handler._json(200, {"modules": [dict(row) for row in rows]})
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

    def _record_spawn_issue(self, db, task_id, repo, issue, payload, token):
        remote = {}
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
            "attachments": [],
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
        _append_audit(db, task_id, "issue-gateway", "issue-snapshot-recorded", "issue", event_id, {
            "repo": repo, "issue": issue, "snapshot_digest": digest,
        })

    def spawn(self, payload, retry_of=None, retry_key=None, inherited_role=None):
        gateway, handler = self.gateway, self.handler
        gateway._reject_credentials(payload, handler.headers.get("Authorization", "").removeprefix("Bearer "))
        nested = payload.get("payload")
        reserved = {"repository_auth", "worker_id", "task_id"}
        if reserved.intersection(payload) or (
                isinstance(nested, dict) and reserved.intersection(nested)):
            raise ValueError("gateway-assignment-required")
        repo, issue = gateway._identity(payload)
        policy = gateway._github_app().policy(repo)
        if handler.actions_repo and handler.actions_repo.lower() != policy["repository"].lower():
            raise PermissionError("repository-mismatch")
        if not handler.actions_repo:
            user_token = handler.headers.get("X-GitHub-User-Token", "")
            gateway._reject_credentials(payload, user_token)
            gateway._github_app().authorize_user(repo, user_token)
        token = gateway._github_app().mint(repo)["token"]
        gateway._reject_credentials(payload, token)
        validated_role = gateway._validate_repository(repo, issue, token)
        role = inherited_role if retry_of else validated_role
        task_id = gateway._validate_assigned_task_id(gateway.uuid.uuid4().hex)
        assigned = gateway.copy.deepcopy(payload)
        assigned.pop("role", None)
        assigned["task_id"], assigned["task_role"], assigned["repository_auth"] = task_id, role, "github-app"
        now = time.time()
        db = gateway._task_db()
        try:
            db.execute("BEGIN IMMEDIATE")
            old = None
            if repo is not None and issue is not None and not retry_of:
                old = db.execute("SELECT * FROM tasks WHERE lower(repo)=lower(?) AND issue=? AND retry_of IS NULL",
                                 (repo, issue)).fetchone()
            if old:
                db.commit()
                handler._json(202 if old["status"] != "failed" else 409, {
                    "task_id": old["task_id"], "repo": repo, "status": old["status"], "replayed": True})
                return
            parent = None
            if retry_of:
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
            db.execute("""INSERT INTO tasks(
                task_id,repo,issue,status,payload,role,retry_of,retry_key,config_version,config_hash,
                retry_feedback,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (task_id, repo, issue, "queued", json.dumps(assigned, sort_keys=True), role,
                 retry_of, retry_key, config["config_version"], config["config_hash"],
                 parent["retry_feedback"] if parent else None, now, now))
            self._record_spawn_issue(db, task_id, repo, issue, assigned, token)
            db.commit()
            gateway.ACCEPTED_TASKS.labels(kind="retry" if retry_of else "initial").inc()
            handler._json(202, {"task_id": task_id, "repo": repo, "status": "queued"})
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def retry(self, payload):
        _gateway, handler = self.gateway, self.handler
        if set(payload) != {"retry_key"} or not isinstance(payload["retry_key"], str) or not re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", payload["retry_key"]):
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
        self.spawn(original, retry_of=task_id, retry_key=payload["retry_key"], inherited_role=task["role"])

    def _broker_claims(self):
        return self.gateway.task_signing.supervisor_authorization(
            self.handler.headers.get("Authorization", ""))

    def reserve(self, payload):
        self._broker_claims()
        owner = payload.get("owner")
        maximum = payload.get("max_active_tasks", 2)
        if (set(payload) != {"owner", "max_active_tasks"} or not isinstance(owner, str)
                or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", owner)
                or type(maximum) is not int or not 1 <= maximum <= 2):
            raise ValueError("invalid-reserve-request")
        db = self.gateway._task_db()
        now = time.time()
        try:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("""SELECT * FROM tasks WHERE status='queued'
                OR (status='running' AND (claimed_at IS NULL OR claimed_at < ?))
                ORDER BY CASE WHEN status='running' THEN 0 ELSE 1 END,rowid LIMIT 1""",
                             (now - 900,)).fetchone()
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
            if (not task or task["status"] != "running" or task["claim_owner"] != payload["owner"]
                    or task["attempts"] != payload["attempt"] or not task["signing_envelope"]):
                db.rollback()
                self.handler._json(409, {"error": "task-claim-lost"})
                return
            canonical = json.dumps(payload["job"], sort_keys=True)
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
        task = self._task_row(task_id)
        if task is None:
            self.handler._json(404, {"error": "task-not-found"})
            return
        self.handler._json(200, self._public_broker_task(task))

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
        if set(payload) != {"owner", "attempt"}:
            raise ValueError("invalid-supervisor-broker-request")
        task = self._task_row(task_id)
        if (not task or task["status"] != "running"
                or task["claim_owner"] != payload["owner"]
                or task["attempts"] != payload["attempt"]):
            self.handler._json(409, {"error": "task-claim-lost"})
            return
        self.handler._json(200, self.gateway._github_app().mint(task["repo"], write=True))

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
