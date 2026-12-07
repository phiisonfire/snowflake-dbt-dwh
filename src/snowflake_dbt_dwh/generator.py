"""Deterministic FHIR histories, built from the Medplum synthetic sample.

The simulation clock and delivery clock are separate: an old resource version
can arrive in a later sync batch without changing meta.lastUpdated.
"""

from __future__ import annotations

import copy
import hashlib
import json
import random
import sqlite3
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid5

MODEL_VERSION = "medplum-synthetic-v1"
ID_NAMESPACE = UUID("df2eb544-87c2-4516-bb43-3da060489bd8")


def iso(value: datetime) -> str:
    return (
        value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    )


@dataclass(frozen=True)
class Settings:
    run_id: str = "demo-v1"
    seed: int = 42
    patients: int = 100
    projects: int = 2
    days: int = 30
    visits: int = 3
    start: str = "2026-01-01T00:00:00+00:00"
    sync_minutes: int = 1440
    edge_cases: bool = False

    def __post_init__(self) -> None:
        if not self.run_id.strip():
            raise ValueError("run_id cannot be empty")
        for name in ("patients", "projects", "visits", "sync_minutes"):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be positive")
        if self.projects > self.patients:
            raise ValueError("projects cannot exceed patients")
        if self.days < 7:
            raise ValueError("days must be at least 7 to fit lifecycle scenarios")
        if self.visits > self.days - 2:
            raise ValueError("visits must be <= days - 2")
        if self.start_time.tzinfo is None:
            raise ValueError("start must include a timezone")

    @property
    def start_time(self) -> datetime:
        parsed = datetime.fromisoformat(self.start)
        if parsed.tzinfo is None:
            raise ValueError("start must include a timezone")
        return parsed.astimezone(UTC)


@dataclass(frozen=True)
class Event:
    event_id: str
    at: datetime  # delivery/commit clock
    kind: str
    resource_type: str
    project_id: str
    id: str
    row: dict | None = None
    cutoff: datetime | None = None


@dataclass
class Plan:
    settings: Settings
    events: list[Event]
    digest: str

    def batches(self) -> list[tuple[int, list[Event]]]:
        groups: dict[int, list[Event]] = {}
        for event in self.events:
            batch = int((event.at - self.settings.start_time).total_seconds()) // (
                self.settings.sync_minutes * 60
            )
            groups.setdefault(batch, []).append(event)
        return sorted(groups.items())

    def expected_counts(self) -> dict[str, int]:
        """Independent in-memory reference result, including logical removals."""
        rows: dict[tuple, dict] = {}
        for event in self.events:
            if event.kind == "append":
                row = event.row
                assert row is not None
                key = (
                    event.resource_type,
                    row["project_id"],
                    row["id"],
                    row["version_id"],
                )
                rows[key] = row
            elif event.kind == "expunge":
                rows = {
                    k: v
                    for k, v in rows.items()
                    if k[:3] != (event.resource_type, event.project_id, event.id)
                }
            elif event.kind == "purge":
                rows = {
                    k: v
                    for k, v in rows.items()
                    if not (
                        k[:2] == (event.resource_type, event.project_id)
                        and v["last_updated"] <= event.cutoff
                    )
                }
        # Re-delivery of pre-erasure data must not resurrect it.
        for event in self.events:
            if event.kind == "expunge":
                rows = {
                    k: v
                    for k, v in rows.items()
                    if k[:3] != (event.resource_type, event.project_id, event.id)
                    or is_destroy(v)
                }
            elif event.kind == "purge":
                rows = {
                    k: v
                    for k, v in rows.items()
                    if not (
                        k[:2] == (event.resource_type, event.project_id)
                        and v["last_updated"] <= event.cutoff
                    )
                }
        counts = {e.resource_type.lower() + "_history": 0 for e in self.events}
        for key in rows:
            counts[key[0].lower() + "_history"] += 1
        return dict(sorted(counts.items()))


def is_destroy(row: dict) -> bool:
    return any(
        t.get("system") == "http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle"
        and t.get("code") == "destroy"
        for t in json.loads(row["content"]).get("meta", {}).get("tag", [])
    )


class Templates:
    """Read only clinical fields from the sample, never clone source identities."""

    def __init__(self, sample_dir: Path):
        path = (sample_dir / "history.sqlite").resolve()
        if not path.is_file():
            raise ValueError(f"Sample SQLite database not found: {path}")
        self.values: dict[str, list[dict]] = {}
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
            for resource in (
                "Patient",
                "Condition",
                "Observation",
                "MedicationRequest",
            ):
                self.values[resource] = [
                    json.loads(content)
                    for (content,) in connection.execute(
                        f'SELECT content FROM "{resource}_History" ORDER BY id, version_id'
                    )
                ]
                if not self.values[resource] and resource in ("Patient", "Observation"):
                    raise ValueError(f"No templates for {resource}")
        self.digest = hashlib.sha256(
            json.dumps(self.values, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.by_patient: dict[str, dict[str, list[dict]]] = {}
        for resource in ("Condition", "MedicationRequest"):
            self.by_patient[resource] = {}
            for body in self.values[resource]:
                subject = body.get("subject", {}).get("reference", "")
                self.by_patient[resource].setdefault(subject, []).append(body)
        panels: dict[str, dict[str, list[dict]]] = {}
        for body in self.values["Observation"]:
            subject = body.get("subject", {}).get("reference", "")
            panels.setdefault(subject, {}).setdefault(
                body["effectiveDateTime"], []
            ).append(body)
        self.panels = {
            patient: [visits[t] for t in sorted(visits)]
            for patient, visits in panels.items()
        }


def build_plan(settings: Settings, sample_dir: Path) -> Plan:
    templates = Templates(sample_dir)
    rng = random.Random(settings.seed)
    events: list[Event] = []
    start = settings.start_time
    versions: dict[tuple[str, str], int] = {}
    authors: dict[str, str] = {}

    def uid(label: str) -> str:
        return str(uuid5(ID_NAMESPACE, f"{settings.run_id}:{settings.seed}:{label}"))

    def emit(
        resource: dict, project: str, at: datetime, delivery: datetime | None = None
    ) -> dict:
        body = copy.deepcopy(resource)
        key = (body["resourceType"], body["id"])
        revision = versions.get(key, 0) + 1
        versions[key] = revision
        version = uid(f"version:{key[0]}:{key[1]}:{revision}")
        body["meta"] = {
            **body.get("meta", {}),
            "versionId": version,
            "lastUpdated": iso(at),
            "project": project,
            "author": {"reference": f"Practitioner/{authors[project]}"},
            "tag": body.get("meta", {}).get(
                "tag", [{"system": "urn:synthetic-data", "code": "synthetic"}]
            ),
        }
        row = {
            "id": body["id"],
            "version_id": version,
            "content": json.dumps(body, sort_keys=True, separators=(",", ":")),
            "last_updated": at,
            "project_id": project,
        }
        events.append(
            Event(version, delivery or at, "append", key[0], project, body["id"], row)
        )
        return row

    def ref(resource: str, id_: str) -> dict:
        return {"reference": f"{resource}/{id_}"}

    projects = []
    for n in range(settings.projects):
        project, organization, practitioner = (
            uid(f"project:{n}"),
            uid(f"org:{n}"),
            uid(f"provider:{n}"),
        )
        projects.append((project, organization, practitioner))
        authors[project] = practitioner
        emit(
            {
                "resourceType": "Project",
                "id": project,
                "name": f"Synthetic clinic {n + 1}",
            },
            project,
            start,
        )
        emit(
            {
                "resourceType": "Organization",
                "id": organization,
                "active": True,
                "name": f"Synthetic clinic {n + 1}",
            },
            project,
            start,
        )
        emit(
            {
                "resourceType": "Practitioner",
                "id": practitioner,
                "active": True,
                "name": [{"family": f"SyntheticProvider{n + 1}", "given": ["Test"]}],
            },
            project,
            start,
        )

    for n in range(settings.patients):
        project, organization, practitioner = projects[n % settings.projects]
        patient = uid(f"patient:{n}")
        registered = start + timedelta(minutes=1, seconds=n)
        source_patient = templates.values["Patient"][
            n % len(templates.values["Patient"])
        ]
        source_reference = f"Patient/{source_patient['id']}"
        birthday = source_patient.get("birthDate", "1980-01-01")
        gender = source_patient.get("gender", "unknown")
        patient_body = {
            "resourceType": "Patient",
            "id": patient,
            "active": True,
            "identifier": [{"system": "urn:synthetic:mrn", "value": f"SYN-{n:07d}"}],
            "name": [
                {"use": "official", "family": f"Synthetic{n:07d}", "given": ["Test"]}
            ],
            "birthDate": birthday,
            "gender": gender,
            "managingOrganization": ref("Organization", organization),
            "generalPractitioner": [ref("Practitioner", practitioner)],
        }
        emit(patient_body, project, registered)
        if rng.random() < 0.45:
            updated_patient = copy.deepcopy(patient_body)
            updated_patient["telecom"] = [
                {"system": "email", "value": f"patient-{n}@example.invalid"}
            ]
            emit(
                updated_patient, project, start + timedelta(days=2, hours=17, seconds=n)
            )

        for index, condition in enumerate(
            templates.by_patient["Condition"].get(source_reference, [])
        ):
            emit(
                {
                    "resourceType": "Condition",
                    "id": uid(f"condition:{n}:{index}"),
                    "subject": ref("Patient", patient),
                    "code": copy.deepcopy(condition["code"]),
                    "clinicalStatus": copy.deepcopy(
                        condition.get(
                            "clinicalStatus",
                            {
                                "coding": [
                                    {
                                        "system": "http://terminology.hl7.org/CodeSystem/condition-clinical",
                                        "code": "active",
                                    }
                                ]
                            },
                        )
                    ),
                    "recordedDate": iso(registered),
                },
                project,
                registered + timedelta(seconds=1, microseconds=index),
            )

        visit_days = sorted(rng.sample(range(1, settings.days - 1), settings.visits))
        for visit, day in enumerate(visit_days):
            at = start + timedelta(
                days=day, hours=rng.randint(8, 16), minutes=rng.randint(0, 59)
            )
            encounter, order, report, task = (
                uid(f"{kind}:{n}:{visit}")
                for kind in ("encounter", "order", "report", "task")
            )
            encounter_body = {
                "resourceType": "Encounter",
                "id": encounter,
                "status": "in-progress",
                "class": {
                    "system": "http://terminology.hl7.org/CodeSystem/v3-ActCode",
                    "code": "AMB",
                },
                "subject": ref("Patient", patient),
                "serviceProvider": ref("Organization", organization),
                "participant": [{"individual": ref("Practitioner", practitioner)}],
                "period": {"start": iso(at)},
            }
            emit(encounter_body, project, at)
            order_body = {
                "resourceType": "ServiceRequest",
                "id": order,
                "status": "active",
                "intent": "order",
                "subject": ref("Patient", patient),
                "encounter": ref("Encounter", encounter),
                "requester": ref("Practitioner", practitioner),
                "authoredOn": iso(at),
                "code": {"text": "Synthetic vital signs assessment"},
            }
            emit(order_body, project, at + timedelta(minutes=2))
            task_body = {
                "resourceType": "Task",
                "id": task,
                "status": "in-progress",
                "intent": "order",
                "for": ref("Patient", patient),
                "focus": ref("ServiceRequest", order),
                "owner": ref("Practitioner", practitioner),
                "authoredOn": iso(at),
            }
            emit(task_body, project, at + timedelta(minutes=3))
            result_refs = []
            # Use measurements together from one sampled patient/time, preserving
            # relationships such as BMI/height/weight instead of independent noise.
            panels = templates.panels.get(source_reference)
            if not panels:
                raise ValueError(
                    f"Sample patient has no measurement panels: {source_reference}"
                )
            panel = panels[visit % len(panels)]
            for index, measurement in enumerate(panel):
                observation = uid(f"observation:{n}:{visit}:{index}")
                body = {
                    "resourceType": "Observation",
                    "id": observation,
                    "status": "preliminary",
                    "category": copy.deepcopy(measurement.get("category", [])),
                    "code": copy.deepcopy(measurement["code"]),
                    "subject": ref("Patient", patient),
                    "encounter": ref("Encounter", encounter),
                    "basedOn": [ref("ServiceRequest", order)],
                    "effectiveDateTime": iso(at + timedelta(minutes=6)),
                    "valueQuantity": copy.deepcopy(measurement["valueQuantity"]),
                }
                emit(body, project, at + timedelta(minutes=7, seconds=index))
                body["status"] = "final"
                emit(body, project, at + timedelta(minutes=15, seconds=index))
                if index == 0 and rng.random() < 0.2:
                    body["status"] = "amended"
                    body["note"] = [
                        {
                            "text": "Synthetic administrative correction; result confirmed."
                        }
                    ]
                    emit(body, project, at + timedelta(hours=2))
                result_refs.append(ref("Observation", observation))
            report_body = {
                "resourceType": "DiagnosticReport",
                "id": report,
                "status": "preliminary",
                "code": {"text": "Synthetic vital signs report"},
                "subject": ref("Patient", patient),
                "encounter": ref("Encounter", encounter),
                "basedOn": [ref("ServiceRequest", order)],
                "result": result_refs,
                "effectiveDateTime": iso(at + timedelta(minutes=6)),
            }
            emit(report_body, project, at + timedelta(minutes=8))
            report_body.update(status="final", issued=iso(at + timedelta(minutes=20)))
            emit(report_body, project, at + timedelta(minutes=20))
            order_body["status"] = "completed"
            emit(order_body, project, at + timedelta(minutes=21))
            task_body["status"] = "completed"
            emit(task_body, project, at + timedelta(minutes=22))
            encounter_body["status"] = "finished"
            encounter_body["period"]["end"] = iso(at + timedelta(minutes=30))
            emit(encounter_body, project, at + timedelta(minutes=30))
        for index, medication in enumerate(
            templates.by_patient["MedicationRequest"].get(source_reference, [])
        ):
            # Reference-only medications would introduce missing Medication resources.
            drug = copy.deepcopy(
                medication.get(
                    "medicationCodeableConcept", {"text": "Synthetic medication"}
                )
            )
            body = {
                "resourceType": "MedicationRequest",
                "id": uid(f"medication:{n}:{index}"),
                "status": "active",
                "intent": "order",
                "subject": ref("Patient", patient),
                "requester": ref("Practitioner", practitioner),
                "medicationCodeableConcept": drug,
                "authoredOn": iso(registered),
            }
            if "dosageInstruction" in medication:
                # Only retain text/timing/route: references and source dates must not leak.
                body["dosageInstruction"] = [
                    {
                        key: copy.deepcopy(d[key])
                        for key in ("text", "timing", "route")
                        if key in d
                    }
                    for d in medication["dosageInstruction"]
                ]
            emit(body, project, registered + timedelta(minutes=1, microseconds=index))

    if settings.edge_cases:
        project = projects[0][0]
        patient = uid("patient:0")
        # Dedicated resources keep scenario effects separate from normal reports.
        for label in ("restore", "deleted", "expunge", "retention", "late"):
            body = {
                "resourceType": "Condition",
                "id": uid(f"edge:{label}"),
                "subject": ref("Patient", patient),
                "code": {"text": f"Synthetic scenario: {label}"},
            }
            row = emit(
                body,
                project,
                start + timedelta(hours=1),
                delivery=start + timedelta(days=2) if label == "late" else None,
            )
            if label in ("restore", "deleted"):
                emit(
                    {
                        "resourceType": "Condition",
                        "id": body["id"],
                        "meta": {"deleted": True},
                    },
                    project,
                    start + timedelta(days=1, hours=1),
                )
                if label == "restore":
                    emit(body, project, start + timedelta(days=2, hours=1))
            elif label == "expunge":
                at = start + timedelta(days=3, hours=1)
                events.append(
                    Event(
                        uid("expunge-event"),
                        at,
                        "expunge",
                        "Condition",
                        project,
                        body["id"],
                    )
                )
                emit(
                    {
                        "resourceType": "Condition",
                        "id": body["id"],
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
                    project,
                    at + timedelta(microseconds=1),
                )
                events.append(
                    Event(
                        uid("stale-expunge-replay"),
                        start + timedelta(days=4),
                        "append",
                        "Condition",
                        project,
                        body["id"],
                        row,
                    )
                )
            elif label == "late":
                updated = copy.deepcopy(body)
                updated["code"]["text"] += " (updated)"
                emit(updated, project, start + timedelta(days=1, hours=1))
                # Version 1 arrives after version 2, followed by duplicate delivery.
                events.append(
                    Event(
                        uid("late-replay"),
                        start + timedelta(days=3),
                        "append",
                        "Condition",
                        project,
                        body["id"],
                        row,
                    )
                )
            elif label == "retention":
                emit(body, project, start + timedelta(days=2, hours=2))
                cutoff = start + timedelta(days=1)
                events.append(
                    Event(
                        uid("retention-event"),
                        start + timedelta(days=5),
                        "purge",
                        "Condition",
                        project,
                        "",
                        cutoff=cutoff,
                    )
                )
                events.append(
                    Event(
                        uid("stale-retention-replay"),
                        start + timedelta(days=6),
                        "append",
                        "Condition",
                        project,
                        body["id"],
                        row,
                    )
                )

    # Python's stable sort preserves source order for equal delivery timestamps.
    events.sort(key=lambda e: e.at)
    fingerprint = hashlib.sha256(
        json.dumps(
            {
                "model": MODEL_VERSION,
                "settings": asdict(settings),
                "templates": templates.digest,
            },
            sort_keys=True,
        ).encode()
    )
    # Actual events also fingerprint the plan: code changes must invalidate
    # checkpoints even if the public model version was accidentally unchanged.
    for event in events:
        fingerprint.update(
            json.dumps(asdict(event), sort_keys=True, default=iso).encode()
        )
    return Plan(settings, events, fingerprint.hexdigest())
