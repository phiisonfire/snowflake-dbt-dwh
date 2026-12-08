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

from .source import DEFAULT_EXCLUDED, SourceVersion, normalize

MODEL_VERSION = "medplum-synthetic-v2"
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
    profile: str = "core"
    clinics_per_project: int = 2
    include_types: tuple[str, ...] = ()
    exclude_types: tuple[str, ...] = ()
    backfill_start: str | None = None
    simulate_windows: bool = False
    overlap_minutes: int = 10
    lag_minutes: int = 2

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
        if self.profile not in ("core", "requirements"):
            raise ValueError("profile must be core or requirements")
        if (
            self.clinics_per_project < 1
            or min(self.overlap_minutes, self.lag_minutes) < 0
        ):
            raise ValueError("invalid clinic count or window settings")
        if self.include_types and self.exclude_types:
            raise ValueError("include_types and exclude_types are mutually exclusive")
        if self.backfill_start:
            stamp = datetime.fromisoformat(self.backfill_start)
            if stamp.tzinfo is None:
                raise ValueError("backfill_start must include a timezone")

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
    seq: int | None = None
    deleted_at: datetime | None = None
    scenario: str = ""


@dataclass
class Plan:
    settings: Settings
    events: list[Event]
    digest: str
    source_events: list[Event] | None = None

    def batches(self) -> list[tuple[int, list[Event]]]:
        groups: dict[int, list[Event]] = {}
        for event in self.events:
            batch = int((event.at - self.settings.start_time).total_seconds()) // (
                self.settings.sync_minutes * 60
            )
            groups.setdefault(batch, []).append(event)
        return sorted(groups.items())

    def expected_counts(self) -> dict[str, int]:
        return {table: len(rows) for table, rows in self.expected_rows().items()}

    def expected_rows(self) -> dict[str, list[dict]]:
        from .oracle import expected_rows

        return expected_rows(
            self.source_events if self.source_events is not None else self.events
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
    clinics: dict[str, list[str]] = {}
    patient_clinics: dict[str, str] = {}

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
        subject = body.get("subject", body.get("for", {})).get("reference", "")
        clinic = patient_clinics.get(body["id"]) or patient_clinics.get(
            subject.removeprefix("Patient/")
        )
        if settings.profile == "requirements":
            if (
                body["resourceType"] == "Organization"
                and body["id"] in clinics[project]
            ):
                clinic = body["id"]
            clinic = clinic or clinics[project][0]
            body["meta"].setdefault(
                "compartment",
                [
                    {"reference": f"Organization/{value}"}
                    for value in (
                        clinics[project]
                        if body["resourceType"] == "Practitioner"
                        else [clinic]
                    )
                ],
            )
        row = normalize(
            SourceVersion(key[0], body["id"], version, json.dumps(body), at, project)
        )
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
        clinics[project] = [organization] + [
            uid(f"clinic:{n}:{j}") for j in range(1, settings.clinics_per_project)
        ]
        emit(
            {
                "resourceType": "Project",
                "id": project,
                "name": f"Synthetic clinic {n + 1}",
            },
            project,
            start,
        )

        if settings.profile == "requirements":
            for j, clinic in enumerate(clinics[project][1:], 2):
                emit(
                    {
                        "resourceType": "Organization",
                        "id": clinic,
                        "active": True,
                        "name": f"Synthetic project {n + 1} clinic {j}",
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
        if settings.profile == "requirements":
            organization = clinics[project][
                (n // settings.projects) % settings.clinics_per_project
            ]
        patient_clinics[patient] = organization
        registration_day = (
            min(n % max(1, settings.days // 3), settings.days - settings.visits - 2)
            if settings.profile == "requirements"
            else 0
        )
        dormant = (
            settings.profile == "requirements" and settings.days >= 370 and n % 5 == 0
        )
        if dormant:
            registration_day = 0
        registered = start + timedelta(days=registration_day, minutes=1, microseconds=n)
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
            emit(updated_patient, project, registered + timedelta(days=2, hours=17))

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

        visit_days = (
            list(range(1, settings.visits + 1))
            if dormant
            else sorted(
                rng.sample(
                    range(registration_day + 1, settings.days - 1), settings.visits
                )
            )
        )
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
            duration = rng.choice((25, 35, 50))
            encounter_body["period"]["end"] = iso(at + timedelta(minutes=duration))
            emit(encounter_body, project, at + timedelta(minutes=duration))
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

    if settings.profile == "requirements":
        from .workflows import add_workflows

        add_workflows(settings, events, emit, uid, ref, projects, clinics)

    if settings.edge_cases:
        from .scenarios import add_scenarios

        add_scenarios(settings, events, emit, uid, ref, projects)

    filtered = []
    since = (
        datetime.fromisoformat(settings.backfill_start)
        if settings.backfill_start
        else None
    )
    excluded = DEFAULT_EXCLUDED | set(settings.exclude_types)
    for event in events:
        if (
            event.resource_type in excluded
            or settings.include_types
            and event.resource_type not in settings.include_types
        ):
            filtered.append(
                Event(
                    event.event_id,
                    event.at,
                    "excluded",
                    event.resource_type,
                    event.project_id,
                    event.id,
                    scenario="type_filter",
                )
            )
        elif event.kind == "append" and since and event.row["last_updated"] < since:
            filtered.append(
                Event(
                    event.event_id,
                    event.at,
                    "excluded",
                    event.resource_type,
                    event.project_id,
                    event.id,
                    scenario="backfill_bound",
                )
            )
        else:
            filtered.append(event)
    events = sorted(filtered, key=lambda e: e.at)
    source_events = list(events)
    if settings.simulate_windows:
        from .simulation import window_deliveries

        events = window_deliveries(events, settings)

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
    return Plan(settings, events, fingerprint.hexdigest(), source_events)
