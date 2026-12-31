import copy
import hashlib
import hmac
import importlib.util
import ipaddress
import json
import logging
import os
import re
import sys
import threading
import time
import urllib.request
import uuid
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import agent_config
import github_webhook
from github_auth import (
    AppUnavailable,
    AuthenticationError,
    AuthorizationError,
    GitHubAuth,
)
from prometheus_client import Counter, Gauge, Histogram, generate_latest
from ready_reconciliation import ReadyReconciliationError
from security import (
    CredentialError,
)
from security import (
    identity as _security_identity,
)
from security import (
    reject_credentials as _security_reject_credentials,
)
from security import (
    validate_assigned_task_id as _security_validate_assigned_task_id,
)
from security import (
    validate_repository as _security_validate_repository,
)
from task_api import TaskAPI
from task_store import connect_task_database

_task_signing_spec = importlib.util.spec_from_file_location(
    "codefactory_gateway_task_signing",
    Path(__file__).with_name("task_signing.py"),
)
if _task_signing_spec is None or _task_signing_spec.loader is None:
    raise RuntimeError("task-signing-module-unavailable")
task_signing = importlib.util.module_from_spec(_task_signing_spec)
_task_signing_spec.loader.exec_module(task_signing)

__all__ = ["copy", "hashlib", "parse_qs", "re", "task_signing", "uuid"]

logger = logging.getLogger("gateway")
# StreamHandler with flushLevel=DEBUG forces every record to flush immediately.
# logging.basicConfig(stream=sys.stdout) uses block buffering when stdout is a
# pipe (e.g. inside a Kubernetes pod), so INFO lines are lost until the buffer
# fills or the process exits — which is why the pod shows no output.
stream = logging.StreamHandler(sys.stdout)
stream.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
stream.flushLevel = logging.DEBUG
logger.addHandler(stream)
logger.setLevel(logging.INFO)
logger.propagate = False

DB_INIT_LOCK = threading.Lock()


@lru_cache(maxsize=1)
def _github_app():
    return GitHubAuth(os.environ)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("redirect-rejected")


def _reject_credentials(payload, *tokens):
    return _security_reject_credentials(payload, *tokens)


def _validate_repository(repo, issue, token):
    return _security_validate_repository(repo, issue, token, _github)


def _identity(payload):
    return _security_identity(payload)


def _task_db():
    path = os.environ.get("TASK_DB_PATH", "/data/tasks/tasks-v3.sqlite3")
    db = connect_task_database(path, DB_INIT_LOCK)
    try:
        agent_config.initialize(db, os.environ)
        return db
    except Exception:
        db.close()
        raise


def _github_project_id():
    return os.environ.get("GITHUB_PROJECT_ID", "")


def _github(method, path, body=None, *, token):
    request = urllib.request.Request(
        "https://api.github.com" + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                 "Content-Type": "application/json"},
    )
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=30) as response:
        raw = response.read(1048577)
        if len(raw) > 1048576:
            raise ValueError("github-response-too-large")
        return json.loads(raw) if raw else None


def _validate_assigned_task_id(task_id):
    return _security_validate_assigned_task_id(task_id)


# --------------------------------------------------------------------------- #
# Metrics
# --------------------------------------------------------------------------- #
# Application-level observability for the task-acceptor gateway. Scraped by the
# central Prometheus server on port 9000 (kept-vs-defer: no second stack).
#   * http_requests_total{method, path, status}  — request counter
#   * http_request_duration_seconds              — request latency histogram
#   * http_request_errors_total                  — error counter
#   * gateway_active_requests_gauge              — in-flight gauge
#   * gateway_healthz_gauge                      — readiness flag
#   * gateway_scrape_interval_seconds            — last /metrics scrape age
# --------------------------------------------------------------------------- #
REQUESTS = Counter(
    "http_requests_total",
    "Total HTTP requests received, by method, path and status code.",
    ["method", "path", "status"],
)
ACCEPTED_TASKS = Counter(
    "gateway_tasks_accepted_total",
    "Durable tasks accepted by the gateway, by intake kind.",
    ["kind"],
)
DURATION = Histogram(
    "http_request_duration_seconds",
    "Request duration in seconds.",
    ["path", "method"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)
ERRORS = Counter(
    "http_request_errors_total",
    "Total HTTP requests that returned a non-2xx status.",
    ["path"],
)
ACTIVE = Gauge("gateway_active_requests_gauge", "Number of in-flight requests.")
HEALTHZ = Gauge("gateway_healthz_gauge", "Readiness flag; 1 when /healthz is OK.")
SCRAPE = Gauge(
    "gateway_scrape_interval_seconds",
    "Age of the last /metrics scrape in seconds.",
)
TASKS_BY_STATUS = Gauge(
    "gateway_tasks_by_status",
    "Number of durable tasks in the task database, by current status.",
    ["status"],
)


def _refresh_task_state_metrics():
    TASKS_BY_STATUS.clear()
    path = os.environ.get("TASK_DB_PATH", "/data/tasks/tasks-v3.sqlite3")
    if not os.path.exists(path):
        return
    db = _task_db()
    try:
        counts = db.execute("SELECT status, COUNT(*) FROM tasks GROUP BY status").fetchall()
    finally:
        db.close()
    for status, count in counts:
        TASKS_BY_STATUS.labels(status=status).set(count)

class Handler(BaseHTTPRequestHandler):
    def _transport_allowed(self):
        mode = os.environ.get("GATEWAY_TRANSPORT_MODE", "")
        if mode == "edge-tls":
            return True
        return mode == "local-http" and ipaddress.ip_address(self.client_address[0]).is_loopback

    def _metric_path(self):
        path = urlsplit(self.path).path
        if path in ("/", "/healthz", "/metrics", "/api/v1/projects/ready/reconcile",
                    github_webhook.WEBHOOK_PATH):
            return path
        return "/api/v1/tasks/:id" if path.startswith("/api/v1/tasks/") else "other"

    def _json(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def _authorized(self):
        self.actions_repo = None
        self.authorization_kind = None
        if "X-Repository-Token" in self.headers or not self._transport_allowed():
            return False
        path = urlsplit(self.path).path
        authorization = self.headers.get("Authorization", "")
        if authorization.startswith("Bearer ") and (
                path.endswith("/retry") or path == "/api/v1/projects/ready/reconcile"):
            self.actions_repo = _github_app().authenticate(authorization[7:])
            self.authorization_kind = "github-actions"
            return True
        management_token = os.environ.get("MANAGEMENT_SERVICE_TOKEN", "")
        authorized = bool(management_token) and hmac.compare_digest(
            authorization.encode(), ("token " + management_token).encode())
        if authorized:
            self.authorization_kind = "management"
        return authorized

    def _lookup(self, db):
        return self._task_api().lookup(db)

    def _task_api(self):
        return TaskAPI(self, sys.modules[__name__])

    def send_response(self, code, message=None):
        self.response_status = code
        super().send_response(code, message)

    def _record_request_metrics(self, method, started_at):
        status = self.response_status if self.response_status is not None else 500
        path = self._metric_path()
        REQUESTS.labels(method=method, path=path, status=str(status)).inc()
        if status >= 300:
            ERRORS.labels(path=path).inc()
        DURATION.labels(path=path, method=method).observe(max(0.0, time.monotonic() - started_at))

    def do_GET(self):
        started_at = time.monotonic()
        self.response_status = None
        try:
            self._handle_get()
        except ValueError as error:
            self._json(400, {"error": str(error)})
        finally:
            self._record_request_metrics("GET", started_at)

    def _handle_get(self):
        logger.info("GET request")
        path = self.path

        if path == "/healthz":
            logger.info("healthz check OK")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
            return
        elif path == "/metrics":
            logger.info("metrics scrape")
            SCRAPE.set(0)
            _refresh_task_state_metrics()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain;version=0.0.4")
            self.end_headers()
            self.wfile.write(generate_latest())
            return

        if urlsplit(path).path == "/api/v1/tasks":
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            self._task_api().list_tasks()
            return

        if urlsplit(path).path == "/api/v1/config":
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            db = _task_db()
            try:
                self._json(200, agent_config.active(db))
            except agent_config.ConfigUnavailable:
                self._json(503, {"error": "agent-config-unavailable"})
            finally:
                db.close()
            return

        if urlsplit(path).path == "/api/v1/audit":
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            self._task_api().audit_records()
            return

        if (urlsplit(path).path.startswith("/api/v1/tasks/")
                and urlsplit(path).path.endswith("/audit")):
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            self._task_api().audit_records()
            return

        if (urlsplit(path).path.startswith("/api/v1/supervisor/tasks/")
                and urlsplit(path).path.endswith("/state")):
            self._task_api().broker_state()
            return

        if urlsplit(path).path == "/api/v1/supervisor/cancellations":
            self._task_api().pending_cancellations()
            return

        if path.startswith("/api/v1/tasks/"):
            if not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            self._task_api().get_task()
            return

        if path != "/":
            self._json(404, {"error": "not-found"})
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok"}')

    def do_POST(self):
        started_at = time.monotonic()
        self.response_status = None
        try:
            self._handle_post()
        finally:
            self._record_request_metrics("POST", started_at)

    def _handle_post(self):
        path = urlsplit(self.path).path
        management_endpoint = (
            path.startswith("/api/v1/tasks/") and path.endswith("/preflight")
        )
        task_callback = bool(re.fullmatch(
            r"/api/v1/tasks/[0-9a-f]{32}(?:/broker)?", path)) and not management_endpoint
        supervisor_endpoint = path.startswith("/api/v1/supervisor/tasks/")
        try:
            if "X-Repository-Token" in self.headers:
                self._json(400, {"error": "repository-token-header-unsupported"})
                return
            if path == github_webhook.WEBHOOK_PATH:
                if self.path != github_webhook.WEBHOOK_PATH:
                    self._json(404, {"error": "not-found"})
                    return
                self._handle_github_webhook()
                return
            if management_endpoint and not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            if not task_callback and not supervisor_endpoint and not self._authorized():
                self._json(401, {"error": "unauthorized"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 1048576:
                raise ValueError("invalid-body-size")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict) or not isinstance(payload.get("payload", {}), dict):
                raise TypeError("invalid-payload")
            if path.endswith("/broker") and task_callback:
                self._task_api().credentials(payload)
            elif path == "/api/v1/supervisor/tasks/reserve":
                self._task_api().reserve(payload)
            elif path == "/api/v1/supervisor/tasks/seal":
                self._task_api().seal(payload)
            elif path == "/api/v1/supervisor/tasks/jobstart":
                self._task_api().jobstart(payload)
            elif path == "/api/v1/supervisor/tasks/joback":
                self._task_api().joback(payload)
            elif path == "/api/v1/supervisor/cancellations/result":
                self._task_api().record_cancellation_result(payload)
            elif re.fullmatch(r"/api/v1/supervisor/tasks/[0-9a-f]{32}/publish", path):
                self._task_api().authorize_publication(payload)
            elif path.endswith("/transition") and supervisor_endpoint:
                self._task_api().broker_transition(payload)
            elif path.endswith("/broker") and supervisor_endpoint:
                self._task_api().supervisor_repository_broker(payload)
            elif path == "/api/v1/config/validate":
                db = _task_db()
                try:
                    self._json(200, agent_config.validate_active_draft(db, payload))
                finally:
                    db.close()
            elif path == "/api/v1/config/apply":
                if (set(payload) != {"draft", "actor"} or not isinstance(payload["draft"], dict)
                        or not isinstance(payload["actor"], str)
                        or not re.fullmatch(r"[A-Za-z0-9._:@/-]{1,128}", payload["actor"])):
                    raise ValueError("invalid-config-apply")
                db = _task_db()
                try:
                    self._json(200, agent_config.apply(db, payload["draft"], payload["actor"]))
                finally:
                    db.close()
            elif path == "/api/v1/projects/ready/reconcile":
                if payload:
                    raise ValueError("invalid-ready-reconciliation-request")
                self._task_api().reconcile_ready_project()
            elif path.endswith("/preflight"):
                self._task_api().gate_verdict(payload)
            elif path.endswith("/quality") and supervisor_endpoint:
                self._task_api().supervisor_quality_verdict(payload)
            elif urlsplit(self.path).path.startswith("/api/v1/supervisor/tasks/"):
                self._supervisor_result(payload)
            elif urlsplit(self.path).path.endswith("/retry") and self.path.startswith("/api/v1/tasks/"):
                self._retry(payload)
            elif re.fullmatch(r"/api/v1/tasks/[0-9a-f]{32}", path):
                self._result(payload)
            else:
                self._json(404, {"error": "not-found"})
        except AuthenticationError:
            self._json(401, {"error": "github-identity-invalid"})
        except AuthorizationError:
            self._json(403, {"error": "repository-not-authorized"})
        except AppUnavailable:
            self._json(503, {"error": "github-app-unavailable"})
        except agent_config.ConfigConflict:
            self._json(409, {"error": "config-version-conflict"})
        except agent_config.ConfigUnavailable:
            self._json(503, {"error": "agent-config-unavailable"})
        except ReadyReconciliationError:
            self._json(503, {"error": "ready-reconciliation-unavailable"})
        except PermissionError:
            self._json(403, {"error": "repository-mismatch"})
        except CredentialError as error:
            self._json(403, {"error": str(error)})
        except task_signing.SigningError as error:
            self._json(401, {"error": str(error)})
        except (ValueError, TypeError, UnicodeDecodeError):
            self._json(400, {"error": "invalid-task-or-result"})

    def _handle_github_webhook(self):
        if not self._transport_allowed():
            self._json(403, {"error": "webhook-transport-not-allowed"})
            return
        secret = os.environ.get("GITHUB_WEBHOOK_SECRET", "")
        if not secret:
            self._json(404, {"error": "not-found"})
            return
        try:
            raw_body = github_webhook.read_body(self.headers, self.rfile)
            delivery = github_webhook.verify_request(self.headers, raw_body, secret)
        except github_webhook.InvalidWebhook as error:
            self._json(400, {"error": str(error)})
            return

        try:
            result = self._task_api().reconcile_github_webhook(delivery)
        except Exception as error:  # noqa: BLE001
            logger.error("github_webhook_reconciliation_failed error_type=%s",
                         type(error).__name__)
            self._json(503, {"error": "webhook-reconciliation-unavailable"})
            return
        if result == "conflict":
            self._json(409, {"error": "webhook-delivery-conflict"})
        elif result == "duplicate":
            self._json(202, {"status": "duplicate"})
        elif result == "processing":
            self._json(503, {"error": "webhook-delivery-processing"})
        else:
            self._json(202, {"status": "accepted"})

    def _retry(self, payload):
        return self._task_api().retry(payload)

    def _result(self, payload):
        return self._task_api().result(payload)

    def _supervisor_result(self, payload):
        return self._task_api().supervisor_result(payload)

    def log_message(self, format, *args):
        logger.info("%s request", self.command)

def _create_server():
    _github_app()
    management = os.environ.get("MANAGEMENT_SERVICE_TOKEN", "")
    if management and (len(management) < 32 or any(character.isspace() for character in management)):
        raise ValueError("management-service-credential-invalid")
    mode = os.environ.get("GATEWAY_TRANSPORT_MODE", "")
    if mode not in ("edge-tls", "local-http"):
        raise ValueError("gateway-transport-mode-required")
    address = "127.0.0.1" if mode == "local-http" else "0.0.0.0"
    return ThreadingHTTPServer((address, 8000), Handler)


def _start_ready_project_poller():
    settings = os.environ
    project_config = (
        settings.get("GITHUB_PROJECT_ID", ""),
        settings.get("GITHUB_PROJECT_STATUS_FIELD_ID", ""),
        settings.get("GITHUB_PROJECTS_TOKEN", ""),
    )
    if not any(project_config):
        return None
    if not all(project_config):
        logger.warning("ready-project-poller-disabled configuration-incomplete")
        return None
    try:
        interval = int(settings.get("GITHUB_PROJECTS_POLL_INTERVAL_SECONDS", "60"))
    except ValueError:
        raise ValueError("ready-project-poll-interval-invalid") from None
    if not 5 <= interval <= 3600:
        raise ValueError("ready-project-poll-interval-invalid")

    api = TaskAPI(None, sys.modules[__name__])

    def poll_forever():
        while True:
            try:
                result = api.poll_ready_project()
                logger.info("ready_project_poll_completed status=%s seen=%s ready=%s admitted=%s removed=%s",
                            result["status"], result["items_seen"], result["ready"],
                            result["admitted"], result["removed"])
            except Exception as error:  # noqa: BLE001
                logger.error("ready_project_poll_failed error_type=%s", type(error).__name__)
            time.sleep(interval)

    poller = threading.Thread(target=poll_forever, name="ready-project-poller", daemon=True)
    poller.start()
    return poller


if __name__ == "__main__":
    server = _create_server()
    _start_ready_project_poller()
    logger.info("gateway starting in %s mode", os.environ["GATEWAY_TRANSPORT_MODE"])
    server.serve_forever()
