import asyncio
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "orchestrator/management"))
sys.path.insert(0, str(ROOT / "orchestrator/worker"))

import worker
from app import create_app
from fastapi.testclient import TestClient


def test_portal_requires_authentication_and_serves_healthy_http(tmp_path):
    static = tmp_path / "portal"
    static.mkdir()
    (static / "index.html").write_text(
        "<!doctype html><title>Code Factory</title>", encoding="utf-8")
    settings = {
        "MANAGEMENT_AUTH_MODE": "admin",
        "MANAGEMENT_PUBLIC_ORIGIN": "https://portal.example.test",
        "MANAGEMENT_ADMIN_USERNAME": "operator",
        "MANAGEMENT_ADMIN_PASSWORD": "correct-password!",
        "MANAGEMENT_STATIC_DIR": str(static),
        "MANAGEMENT_GATEWAY_URL": "http://127.0.0.1:8000",
        "MANAGEMENT_SERVICE_TOKEN": "management-functional-token",
    }
    client = TestClient(create_app(settings))

    assert client.get("/healthz").json() == {"status": "ok"}
    denied = client.get("/")
    assert denied.status_code == 401
    assert denied.headers["www-authenticate"].startswith("Basic ")
    assert client.get("/", auth=("operator", "wrong-password")).status_code == 401

    client.auth = ("operator", "correct-password!")
    portal = client.get("/")
    assert portal.status_code == 200
    assert "Code Factory" in portal.text
    assert portal.headers["cache-control"] == "no-store"
    assert portal.headers["content-security-policy"].startswith("default-src 'self'")
    assert client.get("/management/api/session").json() == {"subject": "operator"}


def test_portal_tls_and_release_readiness_render_from_the_chart():
    chart = ROOT / "helm/orchestrator"
    rendered = subprocess.run([
        "helm", "template", "orchestrator", str(chart),
        "--namespace", "codefactory",
        "--values", str(chart / "example.values.yaml"),
        "--set", "management.enabled=true",
        "--set", "management.ingress.enabled=true",
        "--set", "management.ingress.host=portal.example.test",
        "--set", "management.publicOrigin=https://portal.example.test",
        "--set", "gateway.ingress.host=portal.example.test",
    ], check=True, capture_output=True, text=True)
    resources = [item for item in yaml.safe_load_all(rendered.stdout) if item]
    workloads = {
        item["metadata"]["name"]: item
        for item in resources if item.get("kind") == "Deployment"
    }
    for name in (
        "orchestrator-gateway",
        "orchestrator-management",
        "orchestrator-supervisor",
    ):
        container = workloads[name]["spec"]["template"]["spec"]["containers"][0]
        assert container["readinessProbe"]["httpGet"]["path"] == "/healthz"

    ingresses = {
        item["metadata"]["name"]: item
        for item in resources if item.get("kind") == "Ingress"
    }
    assert "tls" not in ingresses["orchestrator-orchestrator-gateway-ingress"]["spec"]
    assert "tls" not in ingresses["orchestrator-management-ingress"]["spec"]
    portal_paths = ingresses["orchestrator-management-ingress"]["spec"]["rules"][0][
        "http"
    ]["paths"]
    assert portal_paths[0]["path"] == "/"
    assert portal_paths[0]["backend"]["service"]["port"]["number"] == 8081
    worker = next(
        item for item in resources
        if item.get("kind") == "ConfigMap"
        and item["metadata"]["name"] == "orchestrator-worker"
    )
    worker_spec = json.loads(worker["data"]["job-spec.json"])
    assert worker_spec["template"]["spec"]["containers"][0]["securityContext"][
        "allowPrivilegeEscalation"
    ] is True
    assert not any(item.get("kind") == "Secret" for item in resources)


def test_inference_request_response_reaches_the_worker_contract():
    received = []

    class InferenceHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            payload = json.loads(body)
            received.append((self.path, payload, self.headers.get("Authorization")))
            response = json.dumps({
                "id": "chatcmpl-functional",
                "object": "chat.completion",
                "created": 1,
                "model": payload["model"],
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": json.dumps({
                            "edits": [{
                                "path": "src/app.py",
                                "content": "greeting = 'hello'\n",
                            }],
                        }),
                    },
                    "finish_reason": "stop",
                }],
                "usage": {
                    "prompt_tokens": 12,
                    "completion_tokens": 8,
                    "total_tokens": 20,
                },
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), InferenceHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    updates = {
        "CODER_API_KEY": "functional-api-key",
        "CODER_URL": f"http://127.0.0.1:{server.server_port}/v1",
        "CODER_MODEL": "functional-model",
        "CODER_NATIVE_DOWNLOAD": "false",
    }
    previous = {name: os.environ.get(name) for name in updates}
    try:
        os.environ.update(updates)
        edits = asyncio.run(worker._generate_edits(
            {"title": "Update greeting", "body": "Return a greeting"},
            {"src/app.py": "greeting = 'old'\n"},
            {"editable_files": ["src/app.py"]},
            supervisor_plan="Change the greeting and validate the result.",
        ))
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    assert edits == [{
        "path": "src/app.py",
        "content": "greeting = 'hello'\n",
    }]
    assert len(received) == 1
    path, request, authorization = received[0]
    assert path == "/v1/chat/completions"
    assert authorization == "Bearer functional-api-key"
    assert request["model"] == "functional-model"
    user_prompt = json.loads(request["messages"][1]["content"])
    assert user_prompt["plan"] == "Change the greeting and validate the result."
    assert user_prompt["files"] == {"src/app.py": "greeting = 'old'\n"}
