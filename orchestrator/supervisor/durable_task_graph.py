"""LangGraph stages over the gateway-owned v10 broker state."""

import asyncio
import hashlib
import json
import os
import time
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from task_runtime import (
    failure_feedback,
    review_topics,
    safe_judge_review,
    validate_task_id,
)

WORKFLOW_SCHEMA_VERSION = 3


class DurableTaskState(TypedDict, total=False):
    task_id: str
    attempt: int
    schema_version: int
    accepted: bool
    terminal: bool


class DurableTaskFailure(RuntimeError):
    def __init__(self, stage, error):
        super().__init__(str(error))
        self.stage, self.error = stage, error


def _guarded(stage, operation):
    async def run(state, config):
        try:
            validate_task_id(state["task_id"])
            return await operation(state, config)
        except DurableTaskFailure:
            raise
        except Exception as error:
            raise DurableTaskFailure(stage, error) from error
    return run


class DurableTaskWorkflow:
    def __init__(self, supervisor):
        self.supervisor = supervisor

    @staticmethod
    def _owner(config):
        return config["configurable"]["claim_owner"]

    def _task(self, state, config):
        task = self.supervisor.broker.state(state["task_id"])
        readiness = task.get("ready_reconciliation")
        if not isinstance(readiness, dict) or readiness.get("readiness") != "ready":
            raise RuntimeError("ready-revoked")
        if (task["status"] != "running" or task.get("claim_owner") != self._owner(config)
                or task.get("attempts") != state["attempt"]):
            raise RuntimeError("task-claim-lost")
        return task

    @staticmethod
    def _preflight_accepted(task):
        digest = task.get("plan_set_digest")
        set_id = task.get("plan_set_revision_id")
        source_id = task.get("source_revision_id")
        if (not isinstance(task.get("plan"), str) or not task["plan"]
                or not task.get("plan_set_current")
                or not isinstance(digest, str) or not isinstance(set_id, str)
                or not isinstance(source_id, str)):
            return False
        for verdict in task.get("gate_verdicts", []):
            if (isinstance(verdict, dict) and verdict.get("gate") == "preflight"
                    and verdict.get("contract_version") == 1
                    and verdict.get("revision_digest") == digest
                    and verdict.get("plan_set_revision_id") == set_id
                    and verdict.get("source_revision_id") == source_id):
                return verdict.get("verdict") == "ACCEPT"
        return False

    @staticmethod
    def _quality_accepted(task):
        try:
            candidate = json.loads(task.get("result") or "{}")
        except (TypeError, ValueError):
            return False
        patch = candidate.get("patch") if isinstance(candidate, dict) else None
        if not isinstance(patch, str) or not patch:
            return False
        digest = "sha256:" + hashlib.sha256(patch.encode()).hexdigest()
        source_id = task.get("source_revision_id")
        for verdict in task.get("gate_verdicts", []):
            if (isinstance(verdict, dict) and verdict.get("gate") == "quality"
                    and verdict.get("contract_version") == 1
                    and verdict.get("revision_digest") == digest
                    and verdict.get("patch_digest") == digest
                    and verdict.get("source_revision_id") == source_id):
                return verdict.get("verdict") == "PASS"
        return False

    def _runtime(self, task):
        _, runtime = self.supervisor._load_pinned_catalog(task)
        return runtime

    def _transition(self, task, config, **values):
        return self.supervisor.broker.transition(task, self._owner(config), **values)

    def _event(self, task, config, actor, action, outcome, **values):
        self._transition(task, config, event={
            "actor": actor, "action": action, "outcome": outcome, **values,
        })

    def _has_event(self, task, actor, action, outcome):
        # Broker state deliberately exposes no private event history.  The
        # idempotent persisted artifacts are the replay authority.
        return ((action == "plan" and bool(task.get("plan")))
                or (action == "dispatch" and bool(task.get("job_ack")))
                or (action == "publish" and bool(task.get("pr_url"))))

    async def plan(self, state, config):
        supervisor = self.supervisor
        task = self._task(state, config)
        if json.loads(task["payload"]).get("repository_auth") != "github-app":
            raise RuntimeError("task-authentication-unsupported")
        catalog, runtime = supervisor._load_pinned_catalog(task)
        if task["attempts"] >= supervisor.MAX_TOTAL_ATTEMPTS and not task["result"]:
            self._event(task, config, "supervisor", "task", "failed",
                        reason="max-total-attempts-exhausted")
            supervisor._complete_via_gateway(
                task["task_id"], "failed", runtime,
                claim_owner=self._owner(config), attempt=state["attempt"],
                error="max-total-attempts-exhausted")
            return {"terminal": True}
        if not task["plan"] or not task.get("plan_set_current"):
            plan = await supervisor._plan_task(task, catalog, runtime)
            self._transition(task, config, updates={"plan": plan}, event={
                "actor": "supervisor", "action": "plan", "outcome": "recorded",
            }, requeue=True)
            return {"terminal": True}
        else:
            self._event(task, config, "supervisor", "plan", "reused")
        if not self._preflight_accepted(task):
            self._transition(task, config, requeue=True)
            return {"terminal": True}
        return state

    async def dispatch(self, state, config):
        task = self._task(state, config)
        if task["result"]:
            return state
        if task["job_ack"]:
            return state
        runtime = self._runtime(task)
        endpoints = runtime["worker_inference_endpoints"]
        endpoint = endpoints[(task["attempts"] - 1) % len(endpoints)]
        runtime = dict(runtime)
        runtime["coder_url"] = endpoint["url"]
        owner = self._owner(config)
        envelope = task.get("signing_envelope") or self.supervisor.broker.seal(task, owner)
        task = {**task, "signing_envelope": envelope}
        job_name = self.supervisor._worker_job_name(task)
        self.supervisor.broker.jobstart(task, owner, job_name)
        task = self._task(state, config)
        dispatched_name = self.supervisor._dispatch_task(task, runtime)
        if dispatched_name != job_name:
            raise RuntimeError("worker-job-name-mismatch")
        self.supervisor.broker.joback(task, self._owner(config), job_name)
        return state

    async def candidate(self, state, config):
        deadline = time.monotonic() + int(os.environ.get("TASK_RESULT_TIMEOUT_SECONDS", "1800"))
        while time.monotonic() < deadline:
            task = self._task(state, config)
            if task["result"]:
                result = json.loads(task["result"])
                if result.get("status") != "candidate":
                    raise RuntimeError(result.get("error", "worker-candidate-failed"))
                if result.get("attempt") != state["attempt"]:
                    raise RuntimeError("task-attempt-mismatch")
                return state
            self._transition(task, config, updates={"claim_renewed": True})
            await asyncio.sleep(float(os.environ.get("TASK_POLL_SECONDS", "5")))
        raise RuntimeError("worker-result-timeout")

    def _retry_rejected(self, state, config, task, score, review):
        if state["attempt"] >= self.supervisor.MAX_TOTAL_ATTEMPTS:
            self.supervisor._complete_via_gateway(
                task["task_id"], "failed", self._runtime(task),
                claim_owner=self._owner(config), attempt=state["attempt"],
                error="judge-rejected-after-eight-attempts", score=score,
                review=safe_judge_review(review, (task["payload"],)))
        else:
            feedback = failure_feedback("judge", "judge-rejected", state["attempt"], review)
            self._transition(task, config, updates={"retry_feedback": feedback}, event={
                "actor": "supervisor", "action": "task", "outcome": "retrying",
                "reason": "judge-rejected", "score": score,
                "review_topics": review_topics(review),
            }, requeue=True)
        return {"accepted": False}

    async def judge(self, state, config):
        task = self._task(state, config)
        candidate = json.loads(task["result"] or "{}")
        candidate_attempt = candidate.pop("attempt", task["attempts"])
        if candidate.get("status") != "candidate" or candidate_attempt != state["attempt"]:
            raise RuntimeError("worker-candidate-failed")
        candidate = self.supervisor._verified_candidate_patch(task, candidate)
        runtime = self._runtime(task)
        score, review = await self.supervisor._judge_candidate(task, candidate, runtime)
        accepted = score >= float(runtime["threshold"])
        patch_digest = "sha256:" + hashlib.sha256(candidate["patch"].encode()).hexdigest()
        validation_digest = "sha256:" + hashlib.sha256(
            json.dumps(candidate.get("validation"), sort_keys=True).encode()).hexdigest()
        quality = self.supervisor.broker.quality_verdict(
            task, self._owner(config), "PASS" if accepted else "REVISE",
            patch_digest, task["config_hash"], score, review_topics(review), [
                "worker-validation:passed",
                "patch-digest:" + patch_digest,
                "validation-digest:" + validation_digest,
                "judge-score:" + format(score, ".6f"),
                "quality-threshold:" + format(float(runtime["threshold"]), ".6f"),
            ])
        if (not isinstance(quality, dict) or quality.get("task_id") != task["task_id"]
                or quality.get("gate") != "quality"
                or quality.get("verdict") != ("PASS" if accepted else "REVISE")):
            raise RuntimeError("quality-verdict-unverified")
        summary = safe_judge_review(review, (
            task["payload"], candidate.get("patch", ""),
            *(edit.get("content", "") for edit in candidate.get("edits", [])),
        ))
        self._event(task, config, "judge", "review",
                    "accepted" if accepted else "rejected",
                    reason=None if accepted else "judge-rejected", score=score,
                    review_topics=review_topics(review),
                    failure_details={"stage": "judge", "code": "review-rejected", "summary": summary}
                    if summary and not accepted else None)
        if not accepted:
            return self._retry_rejected(state, config, task, score, review)
        self._transition(self._task(state, config), config, updates={"judge_review": summary or ""})
        return {"accepted": True}

    async def publish(self, state, config):
        task = self._task(state, config)
        if task["pr_url"]:
            return state
        if not self._quality_accepted(task):
            raise RuntimeError("quality-verdict-required")
        candidate = json.loads(task["result"] or "{}")
        candidate.pop("attempt", None)
        pr_url = self.supervisor._publish_candidate(task, candidate, self._runtime(task))
        self._transition(task, config, updates={"pr_url": pr_url}, event={
            "actor": "supervisor", "action": "publish", "outcome": "completed",
        })
        return state

    async def complete(self, state, config):
        task = self._task(state, config)
        if not self._quality_accepted(task):
            raise RuntimeError("quality-verdict-required")
        if not task["pr_url"]:
            raise RuntimeError("pr-publication-unverified")
        self.supervisor._complete_via_gateway(
            task["task_id"], "completed", self._runtime(task),
            claim_owner=self._owner(config), attempt=state["attempt"],
            pr_url=task["pr_url"], config_version=task["config_version"],
            config_hash=task["config_hash"], review=task["judge_review"],
        )
        return state


def build_durable_task_graph(workflow, checkpointer):
    graph = StateGraph(DurableTaskState)
    for name in ("plan", "dispatch", "candidate", "judge", "publish", "complete"):
        graph.add_node(name, _guarded(
            "planner" if name == "plan" else "judge" if name == "judge"
            else "publish" if name == "publish" else "worker" if name in ("dispatch", "candidate")
            else "supervisor", getattr(workflow, name)))
    graph.add_edge(START, "plan")
    graph.add_conditional_edges("plan", lambda state: END if state.get("terminal") else "dispatch",
                                {"dispatch": "dispatch", END: END})
    graph.add_edge("dispatch", "candidate")
    graph.add_edge("candidate", "judge")
    graph.add_conditional_edges("judge", lambda state: "publish" if state.get("accepted") else END,
                                {"publish": "publish", END: END})
    graph.add_edge("publish", "complete")
    graph.add_edge("complete", END)
    return graph.compile(checkpointer=checkpointer)
