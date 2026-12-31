"""Strict, raw-body verification for GitHub Projects webhook notifications."""

import hashlib
import hmac
import json
import re
from dataclasses import dataclass

MAX_BODY_SIZE = 1_048_576
WEBHOOK_PATH = "/api/v1/webhooks/github"
SUPPORTED_EVENT = "projects_v2_item"
SUPPORTED_ACTIONS = {
    "archived", "converted", "created", "deleted", "edited", "reordered", "restored",
}


class InvalidWebhook(ValueError):
    """A webhook request failed validation."""


@dataclass(frozen=True)
class VerifiedDelivery:
    delivery_id: str
    event: str
    payload_digest: str


def _header_values(headers, name):
    if hasattr(headers, "get_all"):
        values = headers.get_all(name, [])
    else:
        values = [
            value for key, value in headers.items()
            if isinstance(key, str) and key.lower() == name.lower()
        ]
    return list(values or [])


def _one_header(headers, name, *, required=True):
    values = _header_values(headers, name)
    if len(values) != 1:
        if not required and not values:
            return None
        raise InvalidWebhook("invalid-webhook-headers")
    value = values[0]
    if not isinstance(value, str) or not value or value != value.strip():
        raise InvalidWebhook("invalid-webhook-headers")
    return value


def read_body(headers, stream):
    """Read exactly one bounded request body after validating HTTP framing."""
    length = _one_header(headers, "Content-Length")
    if (not re.fullmatch(r"(?:0|[1-9][0-9]{0,9})", length)
            or not 0 < int(length) <= MAX_BODY_SIZE):
        raise InvalidWebhook("invalid-webhook-size")
    if (_one_header(headers, "Transfer-Encoding", required=False) is not None
            or _one_header(headers, "Content-Encoding", required=False) not in (None, "identity")):
        raise InvalidWebhook("invalid-webhook-headers")
    content_type = _one_header(headers, "Content-Type")
    if not re.fullmatch(
            r"application/json(?:\s*;\s*charset=utf-8)?",
            content_type, flags=re.IGNORECASE):
        raise InvalidWebhook("invalid-webhook-content-type")
    body = stream.read(int(length))
    if len(body) != int(length):
        raise InvalidWebhook("invalid-webhook-size")
    return body


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidWebhook("invalid-webhook-content")
        result[key] = value
    return result


def _reject_json_constant(_value):
    raise InvalidWebhook("invalid-webhook-content")


def verify_request(headers, raw_body, secret):
    """Authenticate and validate a Project item event without retaining its payload."""
    if not isinstance(raw_body, bytes) or not 0 < len(raw_body) <= MAX_BODY_SIZE:
        raise InvalidWebhook("invalid-webhook-size")
    if not isinstance(secret, str) or not secret:
        raise InvalidWebhook("webhook-not-configured")

    supplied_signature = _one_header(headers, "X-Hub-Signature-256")
    if not re.fullmatch(r"sha256=[0-9a-f]{64}", supplied_signature):
        raise InvalidWebhook("invalid-webhook-signature")
    expected_signature = "sha256=" + hmac.new(
        secret.encode("utf-8"), raw_body, hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(expected_signature, supplied_signature):
        raise InvalidWebhook("invalid-webhook-signature")

    delivery_id = _one_header(headers, "X-GitHub-Delivery")
    if not re.fullmatch(
            r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
            delivery_id):
        raise InvalidWebhook("invalid-webhook-headers")
    event = _one_header(headers, "X-GitHub-Event")
    if event != SUPPORTED_EVENT:
        raise InvalidWebhook("invalid-webhook-event")

    try:
        payload = json.loads(
            raw_body.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_json_constant,
        )
    except InvalidWebhook:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
        raise InvalidWebhook("invalid-webhook-content") from None
    if not isinstance(payload, dict) or payload.get("action") not in SUPPORTED_ACTIONS:
        raise InvalidWebhook("invalid-webhook-event")
    item = payload.get("projects_v2_item")
    if not isinstance(item, dict):
        raise InvalidWebhook("invalid-webhook-content")
    node_id = item.get("node_id")
    item_id = item.get("id")
    if not ((isinstance(node_id, str) and 1 <= len(node_id) <= 256 and node_id.isprintable())
            or (type(item_id) is int and item_id > 0)):
        raise InvalidWebhook("invalid-webhook-content")

    return VerifiedDelivery(
        delivery_id=delivery_id,
        event=event,
        payload_digest=hashlib.sha256(raw_body).hexdigest(),
    )
