"""Read-only GitHub Projects polling and durable Ready-item reconciliation."""

import hashlib
import json
import re
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from task_store import ensure_task_source_revision

GRAPHQL_URL = "https://api.github.com/graphql"
MAX_RESPONSE_BYTES = 1_048_576
MAX_PROJECT_ITEMS = 10_000
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")

PROJECT_FIELDS_QUERY = """
query ReadyProjectFields($projectId: ID!, $cursor: String) {
  node(id: $projectId) {
    __typename
    ... on ProjectV2 {
      id
      fields(first: 100, after: $cursor) {
        nodes {
          __typename
          ... on ProjectV2SingleSelectField {
            id
            options { name }
          }
        }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}
"""

PROJECT_ITEMS_QUERY = """
query ReadyProjectItems($projectId: ID!, $cursor: String) {
  node(id: $projectId) {
    __typename
    ... on ProjectV2 {
      id
      items(first: 100, after: $cursor, includeArchived: true) {
        nodes {
          id
          updatedAt
          isArchived
          content {
            __typename
            ... on Issue {
              number
              title
              body
              state
              url
              updatedAt
              repository { nameWithOwner }
              labels(first: 100) {
                nodes { name }
                pageInfo { hasNextPage }
              }
            }
          }
          fieldValues(first: 100) {
            nodes {
              __typename
              ... on ProjectV2ItemFieldSingleSelectValue {
                name
                field { ... on ProjectV2SingleSelectField { id } }
              }
            }
            pageInfo { hasNextPage }
          }
        }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}
"""


class ReadyReconciliationError(RuntimeError):
    pass


class GraphQLClient(Protocol):
    def query(self, document: str, variables: dict) -> dict: ...


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("graphql-redirect-rejected")


class GitHubGraphQLClient:
    def __init__(self, token, opener=None):
        if (not isinstance(token, str) or not token or len(token) > 4096
                or any(character.isspace() for character in token)):
            raise ReadyReconciliationError("ready-project-configuration-required")
        self.token = token
        self.opener = opener or urllib.request.build_opener(NoRedirect())

    def query(self, document, variables):
        if (not isinstance(document, str) or not re.match(r"\s*query\b", document)
                or not isinstance(variables, dict)):
            raise ReadyReconciliationError("graphql-query-required")
        request = urllib.request.Request(
            GRAPHQL_URL,
            data=json.dumps({"query": document, "variables": variables}).encode(),
            method="POST",
            headers={
                "Authorization": "Bearer " + self.token,
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
            },
        )
        try:
            with self.opener.open(request, timeout=30) as response:
                raw = response.read(MAX_RESPONSE_BYTES + 1)
                if response.status != 200 or len(raw) > MAX_RESPONSE_BYTES:
                    raise ReadyReconciliationError("ready-project-graphql-unavailable")
                body = json.loads(raw)
        except ReadyReconciliationError:
            raise
        except (OSError, ValueError, TypeError, urllib.error.URLError):
            raise ReadyReconciliationError("ready-project-graphql-unavailable") from None
        if (not isinstance(body, dict) or body.get("errors")
                or not isinstance(body.get("data"), dict)):
            raise ReadyReconciliationError("ready-project-graphql-response-invalid")
        return body["data"]


@dataclass(frozen=True)
class ReadyProjectItem:
    item_id: str
    project_id: str
    item_updated_at: str
    issue_updated_at: str
    repo: str
    issue_number: int
    title: str
    body: str | None
    labels: tuple[str, ...]
    state: str
    html_url: str
    status_field_id: str
    status_name: str | None
    is_archived: bool = False

    @property
    def readiness(self):
        if self.is_archived:
            return "removed"
        return "ready" if self.status_name == "Ready" else "not-ready"

    def project_metadata(self, readiness=None):
        return {
            "project_id": self.project_id,
            "project_item_id": self.item_id,
            "status_field_id": self.status_field_id,
            "status": self.status_name,
            "readiness": readiness or self.readiness,
            "item_updated_at": self.item_updated_at,
            "issue_updated_at": self.issue_updated_at,
            "archived": self.is_archived,
        }

    def issue_snapshot(self, readiness=None):
        status = readiness or self.readiness
        return {
            "title": self.title,
            "body": self.body,
            "labels": list(self.labels),
            "state": self.state,
            "html_url": self.html_url,
            "ready": status == "ready",
            "ready_at": None,
            "ready_actor": None,
            "project": self.project_metadata(status),
        }


@dataclass(frozen=True)
class ReadyProjectSnapshot:
    project_id: str
    status_field_id: str
    items: tuple[ReadyProjectItem, ...]
    unsupported_items: int = 0


class GitHubProjectsProvider:
    def __init__(self, client: GraphQLClient, project_id, status_field_id):
        for value in (project_id, status_field_id):
            if (not isinstance(value, str) or not value or len(value) > 256
                    or any(ord(character) <= 32 for character in value)):
                raise ReadyReconciliationError("ready-project-configuration-required")
        self.client = client
        self.project_id = project_id
        self.status_field_id = status_field_id

    def _project_connection(self, document, key):
        cursor, cursors, nodes = None, set(), []
        for _ in range(1000):
            data = self.client.query(document, {"projectId": self.project_id, "cursor": cursor})
            project = data.get("node")
            if (not isinstance(project, dict) or project.get("__typename") != "ProjectV2"
                    or project.get("id") != self.project_id):
                raise ReadyReconciliationError("ready-project-not-found")
            connection = project.get(key)
            if not isinstance(connection, dict) or not isinstance(connection.get("nodes"), list):
                raise ReadyReconciliationError("ready-project-connection-invalid")
            nodes.extend(connection["nodes"])
            if len(nodes) > MAX_PROJECT_ITEMS:
                raise ReadyReconciliationError("ready-project-too-large")
            page_info = connection.get("pageInfo")
            if not isinstance(page_info, dict) or type(page_info.get("hasNextPage")) is not bool:
                raise ReadyReconciliationError("ready-project-pagination-invalid")
            if not page_info["hasNextPage"]:
                return nodes
            next_cursor = page_info.get("endCursor")
            if not isinstance(next_cursor, str) or not next_cursor or next_cursor in cursors:
                raise ReadyReconciliationError("ready-project-pagination-invalid")
            cursors.add(next_cursor)
            cursor = next_cursor
        raise ReadyReconciliationError("ready-project-too-large")

    def poll(self):
        fields = self._project_connection(PROJECT_FIELDS_QUERY, "fields")
        matching_fields = [
            field for field in fields
            if isinstance(field, dict) and field.get("__typename") == "ProjectV2SingleSelectField"
            and field.get("id") == self.status_field_id
        ]
        if len(matching_fields) != 1:
            raise ReadyReconciliationError("ready-project-status-field-invalid")
        options = matching_fields[0].get("options")
        if (not isinstance(options, list) or not any(
                isinstance(option, dict) and option.get("name") == "Ready" for option in options)):
            raise ReadyReconciliationError("ready-project-ready-option-missing")

        nodes = self._project_connection(PROJECT_ITEMS_QUERY, "items")
        items, unsupported = [], 0
        seen_ids = set()
        for node in nodes:
            if not isinstance(node, dict):
                raise ReadyReconciliationError("ready-project-item-invalid")
            item_id = node.get("id")
            if not isinstance(item_id, str) or not item_id or item_id in seen_ids:
                raise ReadyReconciliationError("ready-project-item-invalid")
            seen_ids.add(item_id)
            content = node.get("content")
            if not isinstance(content, dict) or content.get("__typename") != "Issue":
                unsupported += 1
                continue
            item = self._issue_item(node, content)
            items.append(item)
        return ReadyProjectSnapshot(
            self.project_id, self.status_field_id, tuple(items), unsupported)

    def _issue_item(self, node, content):
        repo = content.get("repository")
        labels = content.get("labels")
        if not isinstance(repo, dict) or not isinstance(labels, dict):
            raise ReadyReconciliationError("ready-project-issue-invalid")
        label_nodes = labels.get("nodes")
        label_page = labels.get("pageInfo")
        if (not isinstance(label_nodes, list) or len(label_nodes) > 100
                or not isinstance(label_page, dict)
                or type(label_page.get("hasNextPage")) is not bool
                or label_page["hasNextPage"]):
            raise ReadyReconciliationError("ready-project-issue-invalid")
        label_names = tuple(label.get("name") for label in label_nodes
                            if isinstance(label, dict) and isinstance(label.get("name"), str))
        if len(label_names) != len(label_nodes):
            raise ReadyReconciliationError("ready-project-issue-invalid")

        field_values = node.get("fieldValues")
        field_page = field_values.get("pageInfo") if isinstance(field_values, dict) else None
        if (not isinstance(field_values, dict) or not isinstance(field_values.get("nodes"), list)
                or not isinstance(field_page, dict)
                or type(field_page.get("hasNextPage")) is not bool):
            raise ReadyReconciliationError("ready-project-item-invalid")
        statuses = []
        for value in field_values["nodes"]:
            if (isinstance(value, dict)
                    and value.get("__typename") == "ProjectV2ItemFieldSingleSelectValue"):
                field = value.get("field")
                if isinstance(field, dict) and field.get("id") == self.status_field_id:
                    statuses.append(value.get("name"))
        if len(statuses) > 1 or any(
                status is not None and (not isinstance(status, str) or len(status) > 256)
                for status in statuses):
            raise ReadyReconciliationError("ready-project-status-invalid")
        if field_page["hasNextPage"] and not statuses:
            raise ReadyReconciliationError("ready-project-status-unavailable")

        number = content.get("number")
        full_name = repo.get("nameWithOwner")
        title, body, state = content.get("title"), content.get("body"), content.get("state")
        url = content.get("url")
        if (type(node.get("isArchived")) is not bool or type(number) is not int or number <= 0
                or not isinstance(full_name, str) or not REPOSITORY.fullmatch(full_name)
                or any(part in (".", "..") for part in full_name.split("/"))
                or not isinstance(title, str) or len(title) > 1024
                or (body is not None and (not isinstance(body, str) or len(body) > 65536))
                or state not in ("OPEN", "CLOSED")
                or url != f"https://github.com/{full_name}/issues/{number}"):
            raise ReadyReconciliationError("ready-project-issue-invalid")
        return ReadyProjectItem(
            item_id=node["id"],
            project_id=self.project_id,
            item_updated_at=_normalize_timestamp(node.get("updatedAt")),
            issue_updated_at=_normalize_timestamp(content.get("updatedAt")),
            repo=full_name,
            issue_number=number,
            title=title,
            body=body,
            labels=label_names,
            state=state.lower(),
            html_url=url,
            status_field_id=self.status_field_id,
            status_name=statuses[0] if statuses else None,
            is_archived=node["isArchived"],
        )


def _normalize_timestamp(value):
    if not isinstance(value, str):
        raise ReadyReconciliationError("ready-project-timestamp-invalid")
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        raise ReadyReconciliationError("ready-project-timestamp-invalid") from None
    if timestamp.tzinfo is None:
        raise ReadyReconciliationError("ready-project-timestamp-invalid")
    return timestamp.astimezone(UTC).isoformat().replace("+00:00", "Z")


class ReadyReconciler:
    def __init__(self, database, prepare_task, persist_task, clock=None):
        self.database = database
        self.prepare_task = prepare_task
        self.persist_task = persist_task
        self.clock = clock or time.time

    def poll(self, provider: GitHubProjectsProvider):
        generation = self._begin_poll(provider.project_id)
        snapshot = provider.poll()
        return self._apply(snapshot, generation)

    def _begin_poll(self, project_id):
        db = self.database()
        try:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT generation FROM ready_project_polls WHERE project_id=?", (project_id,)
            ).fetchone()
            generation = (row["generation"] if row else 0) + 1
            db.execute("""INSERT INTO ready_project_polls(project_id,generation)
                VALUES(?,?) ON CONFLICT(project_id) DO UPDATE SET generation=excluded.generation""",
                       (project_id, generation))
            db.commit()
            return generation
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def _apply(self, snapshot, generation):
        _validate_snapshot(snapshot)
        prepared = {}
        for item in snapshot.items:
            if item.readiness == "ready":
                prepared[item.item_id] = self.prepare_task(item)

        db = self.database()
        now = self.clock()
        counts = {"ready": 0, "not_ready": 0, "removed": 0, "admitted": 0, "reused": 0}
        try:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute(
                "SELECT generation FROM ready_project_polls WHERE project_id=?",
                (snapshot.project_id,),
            ).fetchone()
            if current is None or current["generation"] != generation:
                db.rollback()
                return _summary(snapshot, generation, counts, "superseded")

            for item in snapshot.items:
                readiness = item.readiness
                counts[{"ready": "ready", "not-ready": "not_ready", "removed": "removed"}[readiness]] += 1
                row = db.execute(
                    "SELECT * FROM ready_project_items WHERE project_item_id=?", (item.item_id,)
                ).fetchone()
                if row and (row["project_id"] != item.project_id
                            or row["repo"].lower() != item.repo.lower()
                            or row["issue"] != item.issue_number):
                    raise ReadyReconciliationError("ready-project-item-identity-conflict")
                task_id = row["task_id"] if row else None
                if task_id is None:
                    existing_task = db.execute(
                        """SELECT task_id FROM tasks WHERE lower(repo)=lower(?) AND issue=?
                           AND retry_of IS NULL""", (item.repo, item.issue_number)
                    ).fetchone()
                    task_id = existing_task["task_id"] if existing_task else None

                issue_snapshot = item.issue_snapshot(readiness)
                canonical = json.dumps(issue_snapshot, sort_keys=True, separators=(",", ":"))
                digest = "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()
                if row is None or row["snapshot_digest"] != digest or row["readiness"] != readiness:
                    event_id = _snapshot_event_id(item.project_id, item.item_id, digest)
                    db.execute("""INSERT OR IGNORE INTO issue_records(
                        event_id,task_id,repo,issue,snapshot_digest,snapshot_json,ready_state,
                        ready_at,ready_actor,created_at,updated_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (
                        event_id, task_id, item.repo, item.issue_number, digest, canonical,
                        readiness, None, None, now, now,
                    ))
                    _append_snapshot_audit(db, event_id, item.item_id, digest, canonical, now)
                db.execute("""INSERT INTO ready_project_items(
                    project_item_id,project_id,repo,issue,readiness,snapshot_digest,snapshot_json,
                    poll_generation,task_id,created_at,updated_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(project_item_id) DO UPDATE SET
                    readiness=excluded.readiness,snapshot_digest=excluded.snapshot_digest,
                    snapshot_json=excluded.snapshot_json,poll_generation=excluded.poll_generation,
                    task_id=COALESCE(ready_project_items.task_id,excluded.task_id),
                    updated_at=excluded.updated_at""", (
                    item.item_id, item.project_id, item.repo, item.issue_number, readiness,
                    digest, canonical, generation, task_id, now, now,
                ))

                if readiness != "ready":
                    _revoke_issue_tasks(db, item.repo, item.issue_number, now)

                if readiness == "ready" and task_id is None:
                    admission = self.persist_task(db, item, prepared[item.item_id])
                    task_id = admission["task_id"]
                    counts["admitted" if not admission["replayed"] else "reused"] += 1
                    db.execute(
                        "UPDATE ready_project_items SET task_id=?,updated_at=? WHERE project_item_id=?",
                        (task_id, now, item.item_id),
                    )
                elif readiness == "ready" and task_id:
                    counts["reused"] += 1
                if task_id:
                    event_id = _snapshot_event_id(item.project_id, item.item_id, digest)
                    db.execute("UPDATE issue_records SET task_id=? WHERE event_id=?",
                               (task_id, event_id))
                    ensure_task_source_revision(db, task_id, event_id, now)

            absent = db.execute(
                """SELECT * FROM ready_project_items
                   WHERE project_id=? AND poll_generation<?""",
                (snapshot.project_id, generation),
            ).fetchall()
            for row in absent:
                if row["readiness"] == "removed":
                    db.execute("""UPDATE ready_project_items SET poll_generation=?,updated_at=?
                        WHERE project_item_id=?""",
                               (generation, now, row["project_item_id"]))
                    continue
                counts["removed"] += 1
                previous = json.loads(row["snapshot_json"])
                project = previous.get("project") or {}
                project["readiness"] = "removed"
                project["archived"] = True
                tombstone = {**previous, "ready": False, "project": project}
                canonical = json.dumps(tombstone, sort_keys=True, separators=(",", ":"))
                digest = "sha256:" + hashlib.sha256(canonical.encode()).hexdigest()
                event_id = _snapshot_event_id(
                    row["project_id"], row["project_item_id"], digest)
                db.execute("""INSERT OR IGNORE INTO issue_records(
                    event_id,task_id,repo,issue,snapshot_digest,snapshot_json,ready_state,
                    ready_at,ready_actor,created_at,updated_at
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""", (
                    event_id, row["task_id"], row["repo"], row["issue"], digest, canonical,
                    "removed", None, None, now, now,
                ))
                if row["task_id"]:
                    ensure_task_source_revision(db, row["task_id"], event_id, now)
                _append_snapshot_audit(db, event_id, row["project_item_id"], digest, canonical, now)
                _revoke_issue_tasks(db, row["repo"], row["issue"], now)
                db.execute("""UPDATE ready_project_items SET readiness='removed',
                    snapshot_digest=?,snapshot_json=?,poll_generation=?,updated_at=?
                    WHERE project_item_id=?""",
                           (digest, canonical, generation, now, row["project_item_id"]))
            db.commit()
            return _summary(snapshot, generation, counts, "reconciled")
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()


def _validate_snapshot(snapshot):
    if (not isinstance(snapshot, ReadyProjectSnapshot)
            or not isinstance(snapshot.project_id, str) or not snapshot.project_id
            or len(snapshot.project_id) > 256 or any(ord(c) <= 32 for c in snapshot.project_id)
            or not isinstance(snapshot.status_field_id, str) or not snapshot.status_field_id
            or len(snapshot.status_field_id) > 256 or any(ord(c) <= 32 for c in snapshot.status_field_id)
            or type(snapshot.unsupported_items) is not int or snapshot.unsupported_items < 0
            or not isinstance(snapshot.items, tuple)):
        raise ReadyReconciliationError("ready-project-snapshot-invalid")
    ids = set()
    for item in snapshot.items:
        if (not isinstance(item, ReadyProjectItem) or item.project_id != snapshot.project_id
                or item.status_field_id != snapshot.status_field_id
                or not isinstance(item.item_id, str) or not item.item_id or item.item_id in ids
                or len(item.item_id) > 256 or any(ord(c) <= 32 for c in item.item_id)
                or not isinstance(item.repo, str) or not REPOSITORY.fullmatch(item.repo)
                or any(part in (".", "..") for part in item.repo.split("/"))
                or type(item.issue_number) is not int or item.issue_number <= 0
                or not isinstance(item.title, str) or len(item.title) > 1024
                or (item.body is not None and (not isinstance(item.body, str) or len(item.body) > 65536))
                or not isinstance(item.labels, tuple) or len(item.labels) > 100
                or any(not isinstance(label, str) or len(label) > 128 for label in item.labels)
                or item.state not in ("open", "closed")
                or item.html_url != f"https://github.com/{item.repo}/issues/{item.issue_number}"
                or type(item.is_archived) is not bool
                or (item.status_name is not None
                    and (not isinstance(item.status_name, str) or len(item.status_name) > 256))):
            raise ReadyReconciliationError("ready-project-item-invalid")
        _normalize_timestamp(item.item_updated_at)
        _normalize_timestamp(item.issue_updated_at)
        ids.add(item.item_id)


def _snapshot_event_id(project_id, item_id, digest):
    identity = f"{project_id}\0{item_id}\0{digest}".encode()
    return "ready-" + hashlib.sha256(identity).hexdigest()


def _append_snapshot_audit(db, event_id, item_id, digest, canonical, now):
    audit_id = hashlib.sha256((event_id + "|audit").encode()).hexdigest()
    db.execute("""INSERT OR IGNORE INTO audit_ledger(
        audit_id,task_id,actor,action,object_type,object_id,digest,payload_json,created_at
    ) VALUES(?,NULL,'github-projects-reader','project-item-snapshot',
             'project-item',?,?,?,?)""",
               (audit_id, item_id, digest.removeprefix("sha256:"), canonical, now))


def _revoke_issue_tasks(db, repo, issue, now):
    active = db.execute("""SELECT task_id,attempts,status,job,job_ack,pr_url
        FROM tasks WHERE lower(repo)=lower(?) AND issue=?
          AND status IN ('queued','running')""", (repo, issue)).fetchall()
    for task in active:
        result = json.dumps({
            "status": "aborted",
            "error": "ready-revoked",
            "published_pr_untouched": bool(task["pr_url"]),
        }, sort_keys=True, separators=(",", ":"))
        db.execute("""UPDATE tasks SET status='failed',result=COALESCE(result,?),updated_at=?
            WHERE task_id=? AND status IN ('queued','running')""",
                   (result, now, task["task_id"]))
        details = json.dumps({
            "code": "ready-revoked",
            "published_pr_untouched": bool(task["pr_url"]),
        }, sort_keys=True, separators=(",", ":"))
        db.execute("""INSERT INTO task_events(
            task_id,created_at,attempt,actor,action,outcome,reason,review_topics,failure_details
        ) VALUES(?,?,?,'github-projects-reader','task','cancelled','ready-revoked','[]',?)""",
                   (task["task_id"], now, max(1, task["attempts"]), details))
        if task["status"] == "running":
            job_name = None
            job_record = task["job_ack"] or task["job"]
            if job_record:
                try:
                    job = json.loads(job_record)
                except (TypeError, ValueError):
                    job = None
                if isinstance(job, dict) and isinstance(job.get("name"), str):
                    job_name = job["name"]
            db.execute("""INSERT INTO cancellation_requests(
                task_id,attempt,job_name,reason,status,created_at,updated_at
            ) VALUES(?,?,?,'ready-revoked','pending',?,?)
            ON CONFLICT(task_id,attempt) DO UPDATE SET
                job_name=COALESCE(cancellation_requests.job_name,excluded.job_name),
                status='pending',updated_at=excluded.updated_at""",
                       (task["task_id"], max(1, task["attempts"]), job_name, now, now))
        payload = json.dumps({
            "repo": repo,
            "issue": issue,
            "attempt": task["attempts"],
            "reason": "ready-revoked",
            "published_pr_untouched": bool(task["pr_url"]),
        }, sort_keys=True, separators=(",", ":"))
        audit_id = hashlib.sha256(
            f"{task['task_id']}|{task['attempts']}|ready-revoked".encode()).hexdigest()
        db.execute("""INSERT OR IGNORE INTO audit_ledger(
            audit_id,task_id,actor,action,object_type,object_id,digest,payload_json,created_at
        ) VALUES(?,?,'github-projects-reader','task-cancelled','task',?,?,?,?)""", (
            audit_id, task["task_id"], task["task_id"], hashlib.sha256(payload.encode()).hexdigest(),
            payload, now,
        ))


def _summary(snapshot, generation, counts, status):
    return {
        "status": status,
        "project_id": snapshot.project_id,
        "poll_generation": generation,
        "items_seen": len(snapshot.items),
        "unsupported": snapshot.unsupported_items,
        **counts,
    }
