"""Deterministic patient CRUD rounds with a durable, payload-free change journal.

History and checkpoint commits remain per table. One writer per namespace is
required, as for initial loads. The journal freezes a round before sink writes.
"""

from __future__ import annotations

import copy
import hashlib
import json
import random
from dataclasses import asdict, dataclass
from datetime import timedelta
from uuid import uuid5

import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import EqualTo
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from .generator import ID_NAMESPACE, MODEL_VERSION, Event, Plan, iso
from .oracle import expected_rows, live_rows
from .source import SourceVersion, normalize

CHANGE_SCHEMA = Schema(
    NestedField(1, "run_id", StringType(), required=True),
    NestedField(2, "change_id", LongType(), required=True),
    NestedField(3, "base_hash", StringType(), required=True),
    NestedField(4, "spec", StringType(), required=True),
    NestedField(5, "plan_hash", StringType(), required=True),
    NestedField(6, "state", StringType(), required=True),
    identifier_field_ids=[1, 2],
)


@dataclass(frozen=True)
class ChangeSpec:
    create_patients: int = 2
    update_patients: int = 1
    soft_delete_patients: int = 1
    expunge_patients: int = 1

    def __post_init__(self):
        values = asdict(self).values()
        if any(v < 0 for v in values) or not any(values):
            raise ValueError(
                "CRUD counts must be nonnegative, with at least one change"
            )


def checkpoint_key(run_id: str, change_id: int) -> str:
    return f"change:{hashlib.sha256(run_id.encode()).hexdigest()}:{change_id}"


def references(value):
    if isinstance(value, dict):
        if isinstance(value.get("reference"), str):
            yield value["reference"]
        for child in value.values():
            yield from references(child)
    elif isinstance(value, list):
        for child in value:
            yield from references(child)


def build_change(
    base: Plan, source: list[Event], change_id: int, spec: ChangeSpec
) -> Plan:
    """Build only this round's deliveries, but retain cumulative facts for verify."""
    if change_id < 1:
        raise ValueError("change_id must be positive")
    current = expected_rows(source)
    patients = sorted(
        live_rows(current.get("patient_history", [])),
        key=lambda r: (r["project_id"], r["id"]),
    )
    required = spec.update_patients + spec.soft_delete_patients + spec.expunge_patients
    if len(patients) < max(required, int(spec.create_patients > 0)):
        raise ValueError(
            f"Not enough live patients: have {len(patients)}, need {max(required, 1)}; "
            "reduce CRUD counts"
        )
    rng = random.Random(f"{base.settings.run_id}:{base.settings.seed}:{change_id}")
    rng.shuffle(patients)
    at = max(
        [base.settings.start_time + timedelta(days=base.settings.days)]
        + [e.at for e in source]
        + [e.row["last_updated"] for e in source if e.row is not None]
    ) + timedelta(days=1)
    events = []

    def uid(label):
        return str(
            uuid5(
                ID_NAMESPACE,
                f"{base.settings.run_id}:{base.settings.seed}:change:{change_id}:{label}",
            )
        )

    def emit(body, project, scenario, *, identifier=None):
        stamp = at + timedelta(microseconds=len(events))
        identifier = identifier or body["id"]
        version = uid(f"{scenario}:{project}:{identifier}")
        if body is not None:
            body = copy.deepcopy(body)
            body["meta"] = {
                **body.get("meta", {}),
                "project": project,
                "versionId": version,
                "lastUpdated": iso(stamp),
            }
        row = normalize(
            SourceVersion(
                "Patient",
                identifier,
                version,
                json.dumps(body) if body is not None else "",
                stamp,
                project,
            )
        )
        events.append(
            Event(
                version,
                stamp,
                "append",
                "Patient",
                project,
                identifier,
                row,
                scenario=scenario,
            )
        )

    for n in range(spec.create_patients):
        template = patients[n % len(patients)]
        body = json.loads(template["content"])
        body["id"] = uid(f"patient:{n}")
        body["identifier"] = [{"system": "urn:synthetic:mrn", "value": body["id"]}]
        body["name"] = [
            {"family": f"SyntheticChange{change_id}Patient{n}", "given": ["Test"]}
        ]
        body.pop("telecom", None)
        emit(body, template["project_id"], "crud_create")
    for row in patients[: spec.update_patients]:
        body = json.loads(row["content"])
        body["telecom"] = [
            {
                "system": "email",
                "value": f"{row['id']}.change{change_id}@example.invalid",
            }
        ]
        emit(body, row["project_id"], "crud_update")
    soft_start = spec.update_patients
    hard_start = soft_start + spec.soft_delete_patients
    for row in patients[soft_start:hard_start]:
        emit(None, row["project_id"], "crud_soft_delete", identifier=row["id"])

    # Erase the selected patient plus all incoming references transitively, in
    # the same tenant. Outgoing references to shared providers are not erased.
    erased = {
        ("Patient", r["project_id"], r["id"])
        for r in patients[hard_start : hard_start + spec.expunge_patients]
    }
    resources = {}
    # Retention can remove history while the source resource remains alive.
    source_main = expected_rows([e for e in source if e.kind != "purge"])
    for rows in source_main.values():
        for row in rows:
            body = json.loads(row["content"])
            key = (body["resourceType"], row["project_id"], row["id"])
            resources.setdefault(key, set()).update(references(body))
    while True:
        dependents = {
            key
            for key, refs in resources.items()
            if any(
                (ref.split("/")[0], key[1], ref.split("/")[1]) in erased
                for ref in refs
                if len(ref.split("/")) == 2
            )
        }
        expanded = erased | dependents
        if expanded == erased:
            break
        erased = expanded
    sequence = max(
        [e.seq for e in source if e.seq is not None]
        or [
            (
                int(
                    uuid5(
                        ID_NAMESPACE,
                        f"{base.settings.run_id}:{base.settings.seed}:crud-sequence",
                    )
                )
                & ((1 << 46) - 1)
            )
            << 16
        ]
    )
    for offset, (resource, project, identifier) in enumerate(sorted(erased), 1):
        stamp = at + timedelta(microseconds=len(events))
        events.append(
            Event(
                uid(f"expunge:{resource}:{project}:{identifier}"),
                stamp,
                "expunge",
                resource,
                project,
                identifier,
                seq=sequence + offset,
                deleted_at=stamp,
                scenario="crud_expunge",
            )
        )
    digest = hashlib.sha256(
        json.dumps(
            {
                "model": "patient-crud-v1",
                "base": base.digest,
                "change": change_id,
                "spec": asdict(spec),
                "events": [asdict(e) for e in source + events],
            },
            sort_keys=True,
            default=iso,
        ).encode()
    ).hexdigest()
    return Plan(
        base.settings,
        events,
        digest,
        source + events,
        checkpoint_key(base.settings.run_id, change_id),
    )


def read_journal(catalog, namespace, run_id):
    try:
        table = catalog.load_table((namespace, "generator_changes"))
    except NoSuchTableError:
        return []
    if (
        table.properties.get("synthetic.owner") != MODEL_VERSION
        or table.schema() != CHANGE_SCHEMA
    ):
        raise ValueError(
            "Refusing non-generator or incompatible generator_changes table"
        )
    return table.scan(EqualTo("run_id", run_id)).to_arrow().to_pylist()


def require_complete(catalog, namespace, plan):
    try:
        table = catalog.load_table((namespace, "generator_batches"))
    except NoSuchTableError as exc:
        raise ValueError(
            "Complete the initial load before running incremental changes"
        ) from exc
    if table.properties.get("synthetic.owner") != MODEL_VERSION:
        raise ValueError("Refusing non-generator checkpoints")
    rows = (
        table.scan(EqualTo("run_id", plan.checkpoint_key or plan.settings.run_id))
        .to_arrow()
        .to_pylist()
    )
    if any(r["plan_hash"] != plan.digest for r in rows):
        raise ValueError(
            "Initial settings/sample or previous change plan differs from stored plan"
        )
    if not rows or not {n for n, _ in plan.batches()} <= {r["batch_id"] for r in rows}:
        raise ValueError(
            "Complete the initial load / previous change before the next change"
        )


def prepare_change(catalog, namespace, base, change_id, spec):
    """Read-only preparation: replay stored specs, never infer from partial writes."""
    if change_id < 1:
        raise ValueError("change_id must be positive")
    require_complete(catalog, namespace, base)
    records = {
        r["change_id"]: r
        for r in read_journal(catalog, namespace, base.settings.run_id)
    }
    latest = max(records, default=0)
    if change_id < latest:
        raise ValueError("Change has been superseded; retry the latest change_id only")
    if change_id > latest + 1:
        raise ValueError(
            f"change_id must be sequential; next change_id is {latest + 1}"
        )
    source = list(base.source_events if base.source_events is not None else base.events)
    result = None
    for number in range(1, change_id + 1):
        record = records.get(number)
        if record:
            if record["base_hash"] != base.digest:
                raise ValueError(
                    "Initial settings/sample differs from stored initial plan"
                )
            previous_spec = ChangeSpec(**json.loads(record["spec"]))
            if number == change_id and previous_spec != spec:
                raise ValueError("change_id already belongs to different CRUD counts")
        else:
            previous_spec = spec
        result = build_change(base, source, number, previous_spec)
        if record and record["plan_hash"] != result.digest:
            raise ValueError(
                "Stored change plan differs; restore the original code/settings"
            )
        if number < change_id:
            if not record or record["state"] != "complete":
                raise ValueError("Complete the previous change before the next change")
            require_complete(catalog, namespace, result)
        source = result.source_events
    return result


def save_change(writer, base, plan, change_id, spec, state):
    table = writer._table("generator_changes", CHANGE_SCHEMA)
    if state == "pending":
        existing = (
            table.scan(EqualTo("run_id", base.settings.run_id)).to_arrow().to_pylist()
        )
        if any(
            r["change_id"] == change_id and r["state"] == "complete" for r in existing
        ):
            return
    row = {
        "run_id": base.settings.run_id,
        "change_id": change_id,
        "base_hash": base.digest,
        "spec": json.dumps(asdict(spec), sort_keys=True),
        "plan_hash": plan.digest,
        "state": state,
    }
    table.upsert(
        pa.Table.from_pylist([row], schema=table.schema().as_arrow()),
        join_cols=["run_id", "change_id"],
    )
