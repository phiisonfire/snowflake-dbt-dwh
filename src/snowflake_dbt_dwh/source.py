"""Caremate source-row fixtures and normalization before the Iceberg boundary."""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

DEFAULT_EXCLUDED = frozenset({"Login", "UserSecurityRequest", "JsonWebKey", "AsyncJob"})
SECRET_KEYS = frozenset(
    {
        "passwordHash",
        "mfaSecret",
        "clientSecret",
        "secret",
        "secrets",
        "systemSecret",
        "apiKey",
        "api_key",
        "stripeSecretKey",
        "labApiKey",
        "accessToken",
        "refreshToken",
    }
)
CANARY = "SYNTHETIC_SECRET_CANARY"


class SourceError(ValueError):
    """A source validation failure whose message never contains source content."""


@dataclass(frozen=True)
class SourceVersion:
    resource_type: str
    id: str
    version_id: str
    content: str
    last_updated: datetime
    main_project_id: str | None = None
    main_compartments: tuple[str, ...] = ()


def redact(value):
    if isinstance(value, dict):
        return {k: redact(v) for k, v in value.items() if k not in SECRET_KEYS}
    if isinstance(value, list):
        return [redact(v) for v in value]
    return value


def normalize(version: SourceVersion) -> dict:
    """Normalize a source row without echoing sensitive content in errors."""
    if version.last_updated.tzinfo is None:
        raise ValueError("naive_source_timestamp")
    try:
        body = (
            json.loads(version.content)
            if version.content
            else {
                "resourceType": version.resource_type,
                "id": version.id,
                "meta": {"deleted": True},
            }
        )
    except (ValueError, TypeError) as exc:
        raise ValueError("invalid_json") from exc
    if not isinstance(body, dict) or not isinstance(body.get("meta", {}), dict):
        raise SourceError("invalid_resource_shape")
    if (
        body.get("id") != version.id
        or body.get("resourceType") != version.resource_type
    ):
        raise ValueError("resource_identity_mismatch")
    meta = body.setdefault("meta", {})
    project = meta.get("project") or version.main_project_id
    if not project:
        raise ValueError("missing_project")
    if (
        version.main_project_id
        and meta.get("project")
        and meta["project"] != version.main_project_id
    ):
        raise ValueError("project_mismatch")
    try:
        for identifier in (version.id, version.version_id, project):
            UUID(identifier)
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("invalid_uuid") from exc
    if meta.get("versionId", version.version_id) != version.version_id:
        raise ValueError("version_mismatch")
    if "lastUpdated" in meta:
        try:
            if datetime.fromisoformat(meta["lastUpdated"]) != version.last_updated:
                raise ValueError("timestamp_mismatch")
        except (TypeError, ValueError) as exc:
            raise ValueError("timestamp_mismatch") from exc
    tags = meta.get("tag", [])
    if not isinstance(tags, list) or any(not isinstance(t, dict) for t in tags):
        raise ValueError("invalid_tags")
    if any(
        t.get("system") == "http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle"
        and t.get("code") == "destroy"
        for t in tags
    ):
        raise ValueError("destroy_requires_deletion_event")
    meta.update(
        project=project,
        versionId=version.version_id,
        lastUpdated=version.last_updated.astimezone(UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z"),
    )
    if not version.content and version.main_compartments:
        meta["compartment"] = [{"reference": r} for r in version.main_compartments]
    body = redact(copy.deepcopy(body))
    if version.resource_type == "Binary":
        body.pop("data", None)
    content = json.dumps(body, sort_keys=True, separators=(",", ":"))
    if CANARY in content:
        raise ValueError("unredacted_secret_fixture")
    return {
        "id": version.id,
        "version_id": version.version_id,
        "content": content,
        "last_updated": version.last_updated.astimezone(UTC),
        "project_id": project,
    }


def extract_window(events, lower: datetime, upper: datetime, visible_at: datetime):
    """Read-replica fixture: commit visibility AND exclusive/inclusive bounds."""
    return [
        e
        for e in events
        if e.kind == "append"
        and e.at <= visible_at
        and lower < e.row["last_updated"] <= upper
    ]
