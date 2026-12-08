"""Deterministic negative/lifecycle fixtures. No malformed source payload is exported."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta

from .source import CANARY, DEFAULT_EXCLUDED, SourceVersion, normalize


def add_scenarios(settings, events, emit, uid, ref, projects):
    from .generator import Event

    start = settings.start_time
    project, _, _ = projects[0]
    patient = uid("patient:0")
    ordinal = 0
    # A deterministic per-run sequence segment; allocation order differs from commit order.
    base = (int(uid("deletion-segment").replace("-", ""), 16) & ((1 << 46) - 1)) << 16

    def erase(resource, id_, at, case, commit=None):
        nonlocal ordinal
        ordinal += 1
        if ordinal >= 65536:
            raise ValueError("deletion sequence segment exhausted")
        events.append(
            Event(
                uid(f"delete:{case}:{resource}:{id_}"),
                commit or at,
                "expunge",
                resource,
                project,
                id_,
                seq=base + ordinal,
                deleted_at=at,
                scenario=case,
            )
        )

    def condition(label, at, id_=None):
        body = {
            "resourceType": "Condition",
            "id": id_ or uid(f"edge:{label}"),
            "subject": ref("Patient", patient),
            "code": {"text": f"Synthetic scenario: {label}"},
        }
        return body, emit(body, project, at)

    def replay(row, resource, when, label):
        events.append(
            Event(
                uid(f"replay:{label}"),
                when,
                "append",
                resource,
                row["project_id"],
                row["id"],
                row,
                scenario=label,
            )
        )

    for label in (
        "restore",
        "deleted",
        "expunge",
        "soft_then_expunge",
        "before_first_sync",
    ):
        at = start + (
            timedelta(minutes=10)
            if label == "before_first_sync"
            else timedelta(hours=1)
        )
        body, first = condition(label, at)
        if label in ("restore", "deleted", "soft_then_expunge"):
            # Caremate 5.1.x source writes empty TEXT; normalization uses main.projectId.
            deleted_at = start + timedelta(days=1, hours=1)
            version = uid(f"empty-delete:{label}")
            row = normalize(
                SourceVersion("Condition", body["id"], version, "", deleted_at, project)
            )
            events.append(
                Event(
                    version,
                    deleted_at,
                    "append",
                    "Condition",
                    project,
                    body["id"],
                    row,
                    scenario="empty_content_tombstone",
                )
            )
        if label == "restore":
            emit(body, project, start + timedelta(days=2, hours=1))
        elif label in ("expunge", "soft_then_expunge"):
            if label == "expunge":
                emit(body, project, start + timedelta(days=1, hours=2))
                emit(body, project, start + timedelta(days=2, hours=2))
            erase("Condition", body["id"], start + timedelta(days=3, hours=1), label)
            replay(first, "Condition", start + timedelta(days=4), f"stale_{label}")
        elif label == "before_first_sync":
            # The history version commits late, after the deletion has reached the sink.
            events[-1] = Event(
                first["version_id"],
                start + timedelta(days=3),
                "append",
                "Condition",
                project,
                body["id"],
                first,
                scenario=label,
            )
            erase("Condition", body["id"], start + timedelta(minutes=30), label)

    body, old = condition("late", start + timedelta(hours=1))
    events[-1] = Event(
        old["version_id"],
        start + timedelta(days=2),
        "append",
        "Condition",
        project,
        body["id"],
        old,
        scenario="late_commit",
    )
    body["code"]["text"] += " (updated)"
    emit(body, project, start + timedelta(days=1, hours=1))
    replay(old, "Condition", start + timedelta(days=3), "duplicate_late")

    # Sequence N is allocated first but commits after N+1.
    for label, commit in (("seq_allocated_first", 4), ("seq_committed_first", 3)):
        body, _ = condition(label, start + timedelta(hours=2))
        erase(
            "Condition",
            body["id"],
            start + timedelta(days=2),
            label,
            commit=start + timedelta(days=commit, hours=2),
        )
    # A rolled-back transaction consumes a sequence value, emits no committed deletion.
    body, _ = condition("rollback", start + timedelta(days=1, hours=12))
    ordinal += 1
    events.append(
        Event(
            uid("rollback"),
            start + timedelta(days=2),
            "rollback",
            "Condition",
            project,
            body["id"],
            seq=base + ordinal,
            scenario="rolled_back_delete_sequence_gap",
        )
    )
    for label in ("duplicate_delete", "absent_resource"):
        if label == "absent_resource":
            events.append(
                Event(
                    uid("missing-source-delete"),
                    start + timedelta(days=3),
                    "noop",
                    "Condition",
                    project,
                    uid("never_existed"),
                    scenario="delete_missing_source_no_event",
                )
            )
            continue
        body, _ = (
            condition(label, start + timedelta(hours=3))
            if label == "duplicate_delete"
            else ({"id": uid("never_existed")}, None)
        )
        erase("Condition", body["id"], start + timedelta(days=3, hours=3), label)
        if label == "duplicate_delete":
            last = events[-1]
            events.append(replace(last, at=start + timedelta(days=4, hours=3)))

    # The same UUID can occur in another resource type/project; erase only its exact key.
    body, _ = condition("scoped_delete", start + timedelta(hours=4))
    emit(
        {
            "resourceType": "Observation",
            "id": body["id"],
            "status": "final",
            "code": {"text": "Synthetic scope control"},
            "subject": ref("Patient", patient),
        },
        project,
        start + timedelta(hours=4),
    )
    if len(projects) > 1:
        other = projects[1][0]
        emit(
            {
                "resourceType": "Condition",
                "id": body["id"],
                "code": {"text": "Other tenant control"},
                "subject": ref("Patient", uid("patient:1")),
            },
            other,
            start + timedelta(hours=4),
        )
    erase("Condition", body["id"], start + timedelta(days=3, hours=4), "scoped_delete")

    # A dedicated patient compartment erasure spans several resource types.
    erased_patient = uid("edge:erased_patient")
    emit(
        {"resourceType": "Patient", "id": erased_patient, "active": True},
        project,
        start + timedelta(hours=5),
    )
    erase(
        "Patient", erased_patient, start + timedelta(days=3, hours=5), "patient_erasure"
    )
    for resource in (
        "Encounter",
        "Observation",
        "MedicationRequest",
        "DiagnosticReport",
        "Condition",
    ):
        dependent = {
            "resourceType": resource,
            "id": uid(f"erased-dependent:{resource}"),
            "subject": ref("Patient", erased_patient),
        }
        if resource == "Encounter":
            dependent.update(
                status="finished",
                **{
                    "class": {
                        "system": "http://terminology.hl7.org/CodeSystem/v3-ActCode",
                        "code": "AMB",
                    }
                },
            )
        elif resource == "Observation":
            dependent.update(
                status="final",
                code={"text": "Synthetic erasure fixture"},
                dataAbsentReason={"text": "Synthetic missing result"},
            )
        elif resource == "MedicationRequest":
            dependent.update(
                status="active",
                intent="order",
                medicationCodeableConcept={"text": "Synthetic medication"},
            )
        elif resource == "DiagnosticReport":
            dependent.update(status="final", code={"text": "Synthetic erasure fixture"})
        else:
            dependent["code"] = {"text": "Synthetic erasure fixture"}
        row = emit(dependent, project, start + timedelta(hours=5))
        emit(dependent, project, start + timedelta(days=1, hours=5))
        erase(
            resource,
            dependent["id"],
            start + timedelta(days=3, hours=5),
            "patient_erasure",
        )
        replay(
            row,
            resource,
            start + timedelta(days=4, hours=5),
            f"patient_erasure_{resource}",
        )

    # Exact retention boundary: before and equal are removed, after survives.
    cutoff = start + timedelta(days=1)
    body, old = condition("retention", cutoff - timedelta(microseconds=1))
    emit(body, project, cutoff)
    emit(body, project, cutoff + timedelta(microseconds=1))
    events.append(
        Event(
            uid("retention"),
            start + timedelta(days=5),
            "purge",
            "Condition",
            project,
            "",
            cutoff=cutoff,
            scenario="retention_boundary",
        )
    )
    replay(old, "Condition", start + timedelta(days=6), "stale_retention")

    # Source defects are caught before the output boundary; only reason codes persist.
    def source_case(label, resource, content, main=project):
        id_, version = uid(f"source:{label}"), uid(f"source-version:{label}")
        if isinstance(content, dict):
            content = {"resourceType": resource, "id": id_, **content}
            content = json.dumps(content)
        if resource in DEFAULT_EXCLUDED:
            events.append(
                Event(
                    version,
                    start + timedelta(hours=6),
                    "excluded",
                    resource,
                    project,
                    id_,
                    scenario=label,
                )
            )
            return
        try:
            row = normalize(
                SourceVersion(
                    resource, id_, version, content, start + timedelta(hours=6), main
                )
            )
        except ValueError as exc:
            events.append(
                Event(
                    version,
                    start + timedelta(hours=6),
                    "reject",
                    resource,
                    project,
                    id_,
                    scenario=f"{label}:{exc}",
                )
            )
        else:
            events.append(
                Event(
                    version,
                    start + timedelta(hours=6),
                    "append",
                    resource,
                    project,
                    id_,
                    row,
                    scenario=label,
                )
            )

    source_case(
        "project_fallback", "Condition", {"code": {"text": "Synthetic fallback"}}
    )
    source_case("missing_project", "Condition", {}, main=None)
    source_case("malformed_json", "Condition", "{broken")
    source_case("array_json", "Condition", "[]")
    source_case(
        "forged_destroy_marker",
        "Condition",
        {
            "code": {"text": "Must not leave source"},
            "meta": {
                "deleted": True,
                "tag": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle",
                        "code": "destroy",
                    }
                ],
            },
        },
    )
    for resource, keys in (
        ("User", ("passwordHash", "mfaSecret")),
        ("ClientApplication", ("secret",)),
        ("IdentityProvider", ("clientSecret",)),
        ("Project", ("secret", "systemSecret")),
        ("Bot", ("secrets", "stripeSecretKey", "labApiKey")),
    ):
        source_case(f"redaction_{resource}", resource, {k: CANARY for k in keys})
    source_case(
        "binary_bytes",
        "Binary",
        {"contentType": "application/octet-stream", "data": CANARY},
    )
    source_case("unknown_inline_secret", "Bot", {"code": CANARY})
    for resource in sorted(DEFAULT_EXCLUDED):
        source_case(f"excluded_{resource}", resource, {"secret": CANARY})

    # Controlled DQ violations: omitted compartment/coding and orphan/absolute refs.
    dq = {
        "resourceType": "Observation",
        "id": uid("edge:dq"),
        "status": "final",
        "code": {"text": "Uncoded"},
        "subject": ref("Patient", uid("edge:orphan")),
    }
    row = emit(dq, project, start + timedelta(hours=7))
    data = json.loads(row["content"])
    data["meta"].pop("compartment", None)
    row["content"] = json.dumps(data, sort_keys=True, separators=(",", ":"))
    events[-1] = replace(events[-1], scenario="dq_missing_clinic_uncoded_orphan")
    # Allocate source sequence values in DELETE execution order, not in the
    # order fixture branches happened to be constructed. A rollback consumes a
    # value; duplicate delivery reuses the original allocation.
    allocations = {
        e.event_id: e
        for e in events
        if e.kind in ("expunge", "rollback") and e.seq is not None
    }
    ordered = sorted(allocations.values(), key=lambda e: (e.deleted_at or e.at, e.seq))
    sequence = {e.event_id: base + n for n, e in enumerate(ordered, 1)}
    events[:] = [
        replace(e, seq=sequence[e.event_id]) if e.event_id in sequence else e
        for e in events
    ]
    # Window boundary fixtures are exercised by extract_window's independent tests.
