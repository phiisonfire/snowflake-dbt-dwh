import json
from collections import defaultdict
from dataclasses import replace
from datetime import timedelta
from uuid import UUID, uuid5

import pyarrow as pa
import pytest
from pyiceberg.expressions import And, EqualTo

from snowflake_dbt_dwh.generator import Event, Settings, build_plan
from snowflake_dbt_dwh.iceberg import HISTORY_ARROW, IcebergWriter
from snowflake_dbt_dwh.oracle import live_rows
from snowflake_dbt_dwh.source import (
    CANARY,
    DEFAULT_EXCLUDED,
    SourceVersion,
    extract_window,
    normalize,
)


def run(writer, plan):
    completed = writer.completed(plan)
    for batch, events in plan.batches():
        if batch not in completed:
            writer.write_batch(events)
            writer.mark_complete(plan, batch)


def settings(**kwargs):
    return Settings(patients=4, projects=2, days=7, visits=1, edge_cases=True, **kwargs)


def test_hard_delete_contract_and_backfill(catalog, sample_dir):
    plan = build_plan(settings(), sample_dir)
    writer = IcebergWriter(catalog, "contract")
    run(writer, plan)
    writer.verify(plan)
    erased = [e for e in plan.events if e.kind == "expunge"]
    for event in erased:
        table = catalog.load_table(
            ("contract", event.resource_type.lower() + "_history")
        )
        assert (
            table.scan(
                And(EqualTo("id", event.id), EqualTo("project_id", event.project_id))
            ).count()
            == 0
        )
    feed = writer.deletions.scan().to_arrow().to_pylist()
    assert set(feed[0]) == {"seq", "resource_type", "id", "project_id", "deleted_at"}
    assert len(feed) == len({e.seq for e in erased}) < len(erased)
    scoped = next(e for e in erased if e.scenario == "scoped_delete")
    assert (
        catalog.load_table(("contract", "observation_history"))
        .scan(EqualTo("id", scoped.id))
        .count()
        == 1
    )
    assert (
        catalog.load_table(("contract", "condition_history"))
        .scan(EqualTo("id", scoped.id))
        .count()
        == 1
    )
    rollback = next(e for e in plan.events if e.kind == "rollback")
    assert all(row["id"] != rollback.id for row in feed)
    assert rollback.seq not in {row["seq"] for row in feed}
    missing = next(e for e in plan.events if e.kind == "noop")
    assert all(row["id"] != missing.id for row in feed)
    assert (
        catalog.load_table(("contract", "condition_history"))
        .scan(EqualTo("id", rollback.id))
        .count()
        == 1
    )
    # Full backfill after erasure must not resurrect an old version, even though
    # this replay contains all original source versions, not just the last batch.
    writer.write_batch([e for e in plan.source_events if e.kind == "append"])
    writer.verify(plan)
    original = next(
        e
        for e in plan.events
        if e.row is not None
        and e.id == scoped.id
        and e.project_id == scoped.project_id
        and e.resource_type == "Condition"
    )
    body = json.loads(original.row["content"])
    body["meta"]["tag"] = [
        {
            "system": "http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle",
            "code": "destroy",
        }
    ]
    bad = replace(original, row={**original.row, "content": json.dumps(body)})
    with pytest.raises(ValueError, match="destroy_requires_deletion_event"):
        writer.write_batch([bad])


def test_sequence_allocation_is_not_delivery_order(catalog, sample_dir):
    plan = build_plan(settings(), sample_dir)
    pair = [
        e
        for e in plan.events
        if e.scenario in ("seq_allocated_first", "seq_committed_first")
    ]
    assert pair[0].seq > pair[1].seq
    writer = IcebergWriter(catalog, "sequence")
    for event in pair:
        original = next(
            e for e in plan.events if e.row is not None and e.id == event.id
        )
        writer.write_batch([original, event])
    assert writer.deletions.scan().count() == 2
    assert writer.deliveries.scan().count() == 2
    for event in pair:
        assert (
            catalog.load_table(("sequence", "condition_history"))
            .scan(EqualTo("id", event.id))
            .count()
            == 0
        )


def test_retention_boundary_and_source_main_drift(catalog, sample_dir):
    plan = build_plan(settings(), sample_dir)
    writer = IcebergWriter(catalog, "retention")
    run(writer, plan)
    writer.verify(plan)
    condition = catalog.load_table(("retention", "condition_history"))
    boundary_versions = [
        e
        for e in plan.source_events
        if e.row is not None and '"Synthetic scenario: retention"' in e.row["content"]
    ]
    cutoff = next(e.cutoff for e in plan.events if e.kind == "purge")
    for event in boundary_versions:
        assert condition.scan(
            EqualTo("version_id", event.row["version_id"])
        ).count() == int(event.row["last_updated"] > cutoff)
    reconciliation = (
        catalog.load_table(("retention", "generator_reconciliation"))
        .scan()
        .to_arrow()
        .to_pylist()
    )
    assert any(
        r["source_live_count"] != r["warehouse_live_count"] for r in reconciliation
    )


def test_verify_detects_payload_corruption_with_same_counts(catalog, sample_dir):
    plan = build_plan(Settings(patients=2, projects=1, days=7, visits=1), sample_dir)
    writer = IcebergWriter(catalog, "corrupt")
    run(writer, plan)
    table = catalog.load_table(("corrupt", "patient_history"))
    rows = table.scan().to_arrow().to_pylist()
    body = json.loads(rows[0]["content"])
    body["name"] = [{"text": "Wrong payload"}]
    rows[0]["content"] = json.dumps(body)
    table.overwrite(pa.Table.from_pylist(rows, schema=HISTORY_ARROW))
    with pytest.raises(ValueError, match="identity/content mismatch"):
        writer.verify(plan)


def test_requirements_workflows_and_clinic_scopes(sample_dir):
    plan = build_plan(settings(profile="requirements"), sample_dir)
    kinds = {e.resource_type for e in plan.events if e.row is not None}
    assert {
        "Appointment",
        "Slot",
        "Schedule",
        "Queue",
        "Invoice",
        "Claim",
        "ClaimResponse",
        "PointEvent",
        "PatientPoint",
        "Reward",
        "NotificationMessage",
        "SmartHealthLinkAccess",
        "Specimen",
        "MedicationDispense",
        "MedicationAdministration",
        "Procedure",
        "Immunization",
        "ResearchSubject",
        "AdverseEvent",
        "AEBatch",
        "CallRequest",
    } <= kinds
    clinics = defaultdict(set)
    statuses = defaultdict(set)
    for event in plan.events:
        if event.row is None:
            continue
        content = event.row["content"]
        assert CANARY not in content
        assert event.resource_type not in DEFAULT_EXCLUDED
        body = json.loads(content)
        if event.resource_type == "Patient" and body.get("managingOrganization"):
            clinic = body["managingOrganization"]["reference"]
            clinics[event.project_id].add(clinic)
            assert {"reference": clinic} in body["meta"]["compartment"]
        if "status" in body:
            statuses[event.resource_type].add(body["status"])
    assert all(len(values) == 2 for values in clinics.values())
    assert {"booked", "arrived", "fulfilled", "noshow", "cancelled"} <= statuses[
        "Appointment"
    ]
    assert {"waiting", "called", "in-service", "completed"} <= statuses["Queue"]
    assert any(
        e.kind == "reject" and "forged_destroy_marker" in e.scenario
        for e in plan.events
    )


def test_workflow_references_resolve_and_rejected_specimen_is_recollected(sample_dir):
    plan = build_plan(settings(profile="requirements"), sample_dir)
    identities = {
        (e.project_id, e.resource_type, e.id) for e in plan.events if e.row is not None
    }
    unresolved = []

    def walk(value, event):
        if isinstance(value, dict):
            if "reference" in value:
                resource, identifier = value["reference"].split("/")
                if (event.project_id, resource, identifier) not in identities:
                    unresolved.append((resource, identifier))
            for child in value.values():
                walk(child, event)
        elif isinstance(value, list):
            for child in value:
                walk(child, event)

    specimens = defaultdict(list)
    for event in plan.events:
        if event.row is not None:
            body = json.loads(event.row["content"])
            walk(body, event)
            if event.resource_type == "Specimen":
                specimens[event.id].append(body["status"])
    assert len(set(unresolved)) == 1  # only the deliberate orphan DQ fixture
    assert next(iter(set(unresolved)))[0] == "Patient"
    assert ["unsatisfactory", "available"] in specimens.values()


def test_longitudinal_profile_has_a_twelve_month_churn_fixture(sample_dir):
    plan = build_plan(
        Settings(patients=2, projects=1, days=400, visits=2, profile="requirements"),
        sample_dir,
    )
    encounters = defaultdict(list)
    for event in plan.events:
        if event.resource_type == "Encounter":
            subject = json.loads(event.row["content"])["subject"]["reference"]
            encounters[subject].append(event.at)
    as_of = plan.settings.start_time + timedelta(days=400)
    assert any(
        as_of - max(values) > timedelta(days=365) for values in encounters.values()
    )


def test_type_filters_backfill_and_startup_validation(sample_dir):
    plan = build_plan(
        settings(include_types=("Patient",), backfill_start="2026-01-02T00:00:00Z"),
        sample_dir,
    )
    assert set(plan.expected_rows()) == {"patient_history"}
    assert all(e.row["last_updated"].day >= 2 for e in plan.events if e.row is not None)
    with pytest.raises(ValueError, match="mutually exclusive"):
        settings(include_types=("Patient",), exclude_types=("Bot",))


def source_version(resource="Condition", content=None):
    project = str(UUID(int=1))
    id_, version = str(UUID(int=2)), str(UUID(int=3))
    stamp = Settings().start_time
    body = {"resourceType": resource, "id": id_, "meta": {}, **(content or {})}
    return SourceVersion(resource, id_, version, json.dumps(body), stamp, project)


def test_empty_source_tombstone_and_secret_redaction():
    version = source_version()
    result = normalize(
        replace(version, content="", main_compartments=("Organization/test",))
    )
    body = json.loads(result["content"])
    assert body["meta"]["deleted"] is True
    assert body["meta"]["project"] == version.main_project_id
    assert body["meta"]["versionId"] == version.version_id
    assert body["meta"]["compartment"] == [{"reference": "Organization/test"}]
    for resource, fields in (
        ("User", {"passwordHash": CANARY, "mfaSecret": CANARY}),
        (
            "Project",
            {
                "secret": CANARY,
                "systemSecret": CANARY,
                "identityProvider": {"clientSecret": CANARY},
            },
        ),
        ("Bot", {"config": {"stripeSecretKey": CANARY, "labApiKey": CANARY}}),
        ("Binary", {"data": CANARY}),
    ):
        assert CANARY not in normalize(source_version(resource, fields))["content"]
    with pytest.raises(ValueError, match="missing_project"):
        normalize(replace(version, content="", main_project_id=None))
    with pytest.raises(ValueError, match="unredacted_secret_fixture"):
        normalize(source_version("Bot", {"code": CANARY}))


def test_window_boundaries_and_commit_visibility():
    stamp = Settings().start_time
    lower, upper = stamp + timedelta(minutes=10), stamp + timedelta(minutes=20)
    source = []
    for n, when in enumerate((lower, upper, upper + timedelta(microseconds=1))):
        row = normalize(replace(source_version(), last_updated=when))
        source.append(
            Event(
                str(n), upper, "append", "Condition", row["project_id"], row["id"], row
            )
        )
    source.append(
        replace(source[1], event_id="uncommitted", at=upper + timedelta(minutes=1))
    )
    assert [e.event_id for e in extract_window(source, lower, upper, upper)] == ["1"]


def test_window_reconciliation_recovers_long_transaction(sample_dir):
    plan = build_plan(settings(simulate_windows=True, sync_minutes=60), sample_dir)
    assert any(e.scenario == "reconciliation_backfill" for e in plan.events)
    # Delivered source versions cover the final reference state, despite deletes
    # being committed before some late versions become visible.
    from snowflake_dbt_dwh.oracle import canonical, expected_rows

    actual = expected_rows(plan.events)
    assert {t: sorted(map(canonical, rows)) for t, rows in actual.items()} == {
        t: sorted(map(canonical, rows)) for t, rows in plan.expected_rows().items()
    }


def test_ambiguous_timestamp_is_reported_not_ordered_by_uuid():
    row = normalize(source_version())
    other = dict(row, version_id=str(uuid5(UUID(int=4), "another")))
    with pytest.raises(ValueError, match="source revision"):
        live_rows([row, other])


def test_invalid_deletion_and_cross_tenant_envelope_are_rejected(catalog):
    writer = IcebergWriter(catalog, "invalid")
    row = normalize(source_version())
    event = Event(
        row["version_id"],
        row["last_updated"],
        "append",
        "Condition",
        row["project_id"],
        row["id"],
        row,
    )
    with pytest.raises(ValueError, match="identity mismatch"):
        writer.write_batch([replace(event, project_id=str(UUID(int=9)))])
    with pytest.raises(ValueError, match="positive source deletion sequence"):
        writer.write_batch([replace(event, kind="expunge", row=None, seq=0)])
    with pytest.raises(ValueError, match="unknown source event"):
        writer.write_batch([replace(event, kind="expnge")])
    assert writer.deletions.scan().count() == 0


def test_snapshots_are_not_a_physical_erasure_claim(catalog, sample_dir):
    plan = build_plan(settings(), sample_dir)
    deletion = next(
        e for e in plan.events if e.kind == "expunge" and e.scenario == "expunge"
    )
    versions = [e for e in plan.events if e.row is not None and e.id == deletion.id]
    writer = IcebergWriter(catalog, "snapshots")
    writer.write_batch(versions)
    table = catalog.load_table(("snapshots", "condition_history"))
    before = table.current_snapshot().snapshot_id
    assert table.scan().count() == 3
    writer.write_batch([deletion])
    table.refresh()
    assert table.scan().count() == 0
    assert table.scan(snapshot_id=before).count() == 3


@pytest.mark.parametrize("failure_point", ["controls", "deliveries"])
def test_durable_log_recovers_without_original_batch(
    catalog, sample_dir, monkeypatch, failure_point
):
    plan = build_plan(settings(), sample_dir)
    deletion = next(
        e for e in plan.events if e.kind == "expunge" and e.scenario == "expunge"
    )
    original = next(e for e in plan.events if e.row is not None and e.id == deletion.id)
    writer = IcebergWriter(catalog, "intent")
    writer.write_batch([original])

    def fail(*args, **kwargs):
        raise RuntimeError("crash at metadata commit boundary")

    monkeypatch.setattr(getattr(writer, failure_point), "upsert", fail)
    with pytest.raises(RuntimeError):
        writer.write_batch([deletion])
    assert writer.deletions.scan().count() == 1
    recovered = IcebergWriter(catalog, "intent")
    recovered.write_batch([])
    assert recovered.deliveries.scan().count() == 1
    assert catalog.load_table(("intent", "condition_history")).scan().count() == 0
