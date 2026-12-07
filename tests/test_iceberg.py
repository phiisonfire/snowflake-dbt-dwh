import json
from dataclasses import replace
from datetime import timedelta

import pytest
from pyiceberg.expressions import EqualTo
from pyiceberg.table import Table

from snowflake_dbt_dwh.generator import Settings, build_plan
from snowflake_dbt_dwh.iceberg import HISTORY_SCHEMA, IcebergWriter


def apply_plan(writer, plan):
    completed = writer.completed(plan)
    for batch, events in plan.batches():
        if batch not in completed:
            writer.write_batch(events)
            writer.mark_complete(plan, batch)


def test_real_iceberg_histories_edges_and_replay(catalog, sample_dir):
    plan = build_plan(
        Settings(patients=2, projects=1, days=7, visits=2, edge_cases=True), sample_dir
    )
    writer = IcebergWriter(catalog, "synthetic")
    apply_plan(writer, plan)
    assert writer.verify(plan) == plan.expected_counts()
    snapshots = {
        t: catalog.load_table(t).current_snapshot().snapshot_id
        for t in catalog.list_tables("synthetic")
    }
    apply_plan(writer, plan)
    assert snapshots == {
        t: catalog.load_table(t).current_snapshot().snapshot_id
        for t in catalog.list_tables("synthetic")
    }
    conditions = catalog.load_table(("synthetic", "condition_history"))
    rows = conditions.scan().to_arrow().to_pylist()
    expunge = next(e for e in plan.events if e.kind == "expunge")
    erased = [json.loads(r["content"]) for r in rows if r["id"] == expunge.id]
    assert len(erased) == 1
    assert "code" not in erased[0]
    assert erased[0]["meta"]["tag"][0]["code"] == "destroy"
    source_conditions = {
        json.loads(e.row["content"]).get("code", {}).get("text"): e.id
        for e in plan.events
        if e.resource_type == "Condition" and e.row is not None
    }
    for label, expected_deleted in (("restore", False), ("deleted", True)):
        resource_id = source_conditions[f"Synthetic scenario: {label}"]
        latest = max(
            (r for r in rows if r["id"] == resource_id), key=lambda r: r["last_updated"]
        )
        assert (
            json.loads(latest["content"])["meta"].get("deleted", False)
            == expected_deleted
        )
    purge = next(e for e in plan.events if e.kind == "purge")
    assert all(
        r["last_updated"] > purge.cutoff
        for r in rows
        if r["project_id"] == purge.project_id
    )
    assert conditions.metadata.format_version == 2
    assert conditions.schema() == HISTORY_SCHEMA
    for identifier in catalog.list_tables("synthetic"):
        table = catalog.load_table(identifier)
        if identifier[-1].endswith("_history"):
            data = table.scan().to_arrow().to_pylist()
            assert len(data) == len(
                {(r["project_id"], r["id"], r["version_id"]) for r in data}
            )


def test_retry_after_partial_batch_without_ack(catalog, sample_dir, monkeypatch):
    plan = build_plan(
        Settings(patients=2, projects=1, days=7, visits=2, edge_cases=True), sample_dir
    )
    writer = IcebergWriter(catalog, "retry")
    writer.completed(plan)
    for batch, events in plan.batches():
        if any(e.kind == "expunge" for e in events):
            original = Table.delete

            def fail_after_delete(table, *args, original_delete=original, **kwargs):
                original_delete(table, *args, **kwargs)
                raise RuntimeError("simulated crash after a table commit")

            monkeypatch.setattr(Table, "delete", fail_after_delete)
            with pytest.raises(RuntimeError):
                writer.write_batch(events)
            monkeypatch.setattr(Table, "delete", original)
            assert batch not in writer.completed(plan)
            break
        writer.write_batch(events)
        writer.mark_complete(plan, batch)
    apply_plan(IcebergWriter(catalog, "retry"), plan)
    assert writer.verify(plan) == plan.expected_counts()


def test_resuming_changed_plan_is_rejected(catalog, sample_dir):
    settings = Settings(patients=2, projects=1, days=7, visits=2)
    writer = IcebergWriter(catalog, "changed")
    writer.completed(build_plan(settings, sample_dir))
    with pytest.raises(ValueError, match="different plan"):
        writer.completed(build_plan(replace(settings, patients=3), sample_dir))


def test_namespaces_protect_unrelated_tables(catalog):
    catalog.create_namespace("existing")
    catalog.create_table(("existing", "generator_batches"), schema=HISTORY_SCHEMA)
    with pytest.raises(ValueError, match="non-generator"):
        IcebergWriter(catalog, "existing")


def test_two_runs_are_isolated(catalog, sample_dir):
    writer = IcebergWriter(catalog, "multiple")
    first = build_plan(
        Settings(run_id="first", patients=2, projects=1, days=7, visits=1), sample_dir
    )
    second = build_plan(
        replace(first.settings, run_id="second", edge_cases=True), sample_dir
    )
    apply_plan(writer, first)
    apply_plan(writer, second)
    writer.verify(first)
    writer.verify(second)


def test_late_arrival_retains_source_timestamp(catalog, sample_dir):
    plan = build_plan(
        Settings(patients=2, projects=1, days=7, visits=1, edge_cases=True), sample_dir
    )
    writer = IcebergWriter(catalog, "late")
    late = next(
        e
        for e in plan.events
        if e.row is not None and e.at - e.row["last_updated"] >= timedelta(days=1)
    )
    writer.write_batch([late])
    table = catalog.load_table(("late", "condition_history"))
    assert (
        table.scan(EqualTo("version_id", late.row["version_id"]))
        .to_arrow()["last_updated"][0]
        .as_py()
        == late.row["last_updated"]
    )


def test_out_of_order_version_does_not_overwrite_newer_version(catalog, sample_dir):
    plan = build_plan(
        Settings(patients=2, projects=1, days=7, visits=1, edge_cases=True), sample_dir
    )
    events = [
        e
        for e in plan.events
        if e.row is not None and "Synthetic scenario: late" in e.row["content"]
    ]
    assert events[0].row["last_updated"] > events[1].row["last_updated"]
    writer = IcebergWriter(catalog, "out_of_order")
    for event in events:
        writer.write_batch([event])
    rows = (
        catalog.load_table(("out_of_order", "condition_history"))
        .scan()
        .to_arrow()
        .to_pylist()
    )
    assert len(rows) == 2
    latest = max(rows, key=lambda row: row["last_updated"])
    assert json.loads(latest["content"])["code"]["text"].endswith("(updated)")
