"""Kubernetes API protocol coverage for Ready-revocation worker quiescence."""

import os
from urllib.parse import parse_qs, urlsplit

from task_runtime import cancel_worker_jobs

TASK_ID = "a" * 32
JOB_NAME = "orchestrator-worker-123456789012345678901234-2"
OLDER_JOB_NAME = "orchestrator-worker-123456789012345678901234-1"


class KubernetesAPIProtocolFixture:
    def __init__(self):
        self.jobs = {
            JOB_NAME: {
                "metadata": {
                    "name": JOB_NAME,
                    "labels": {"task-id": TASK_ID, "attempt": "2"},
                },
                "status": {"active": 1},
            },
            OLDER_JOB_NAME: {
                "metadata": {
                    "name": OLDER_JOB_NAME,
                    "labels": {"task-id": TASK_ID, "attempt": "1"},
                },
                "status": {"active": 1},
            },
        }
        self.pods = [
            {
                "metadata": {
                    "name": JOB_NAME + "-pod",
                    "uid": "pod-uid-2",
                    "labels": {
                        "task-id": TASK_ID,
                        "attempt": "2",
                        "job-name": JOB_NAME,
                        "batch.kubernetes.io/job-name": JOB_NAME,
                    },
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {
                    "name": OLDER_JOB_NAME + "-pod",
                    "uid": "pod-uid-1",
                    "labels": {
                        "task-id": TASK_ID,
                        "attempt": "1",
                        "job-name": OLDER_JOB_NAME,
                        "batch.kubernetes.io/job-name": OLDER_JOB_NAME,
                    },
                },
                "status": {"phase": "Running"},
            },
        ]
        self.deletion_requests = []

    @staticmethod
    def _matches(labels, selector):
        return all(
            labels.get(key) == value
            for key, value in (entry.split("=", 1) for entry in selector.split(",") if entry)
        )

    def __call__(self, method, path, body=None):
        parsed = urlsplit(path)
        if "/jobs/" in parsed.path and method in ("DELETE", "GET"):
            name = parsed.path.rsplit("/", 1)[-1]
            if name not in self.jobs:
                raise RuntimeError("kubernetes-api-http-404")
            if method == "DELETE":
                self.deletion_requests.append(name)
                self.jobs[name]["metadata"]["deletionTimestamp"] = "2026-12-30T22:00:00Z"
                return {"status": "Success"}
            return self.jobs[name]
        if parsed.path.endswith("/jobs") and method == "GET":
            selector = parse_qs(parsed.query).get("labelSelector", [""])[0]
            return {"items": [
                job for job in self.jobs.values()
                if self._matches(job["metadata"].get("labels", {}), selector)
            ]}
        if parsed.path.endswith("/pods") and method == "GET":
            selector = parse_qs(parsed.query).get("labelSelector", [""])[0]
            return {"items": [
                pod for pod in self.pods
                if self._matches(pod["metadata"].get("labels", {}), selector)
            ]}
        raise AssertionError(f"unsupported Kubernetes API request: {method} {path}")


def test_delete_acceptance_does_not_complete_until_job_and_pod_quiesce():
    previous_namespace = os.environ.get("POD_NAMESPACE")
    os.environ["POD_NAMESPACE"] = "orchestrator"
    api = KubernetesAPIProtocolFixture()
    try:
        assert not cancel_worker_jobs(TASK_ID, 2, JOB_NAME, api)
        assert api.deletion_requests == sorted([JOB_NAME, OLDER_JOB_NAME])
        assert JOB_NAME in api.jobs
        assert OLDER_JOB_NAME in api.jobs

        del api.jobs[JOB_NAME]
        del api.jobs[OLDER_JOB_NAME]
        api.pods[0]["status"]["phase"] = "Failed"
        assert not cancel_worker_jobs(TASK_ID, 2, JOB_NAME, api)

        api.pods[1]["status"]["phase"] = "Failed"
        assert cancel_worker_jobs(TASK_ID, 2, JOB_NAME, api)
    finally:
        if previous_namespace is None:
            os.environ.pop("POD_NAMESPACE", None)
        else:
            os.environ["POD_NAMESPACE"] = previous_namespace
