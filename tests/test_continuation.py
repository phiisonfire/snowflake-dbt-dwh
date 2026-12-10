import json
from dataclasses import replace

import pytest
from pyiceberg.expressions import EqualTo

from snowflake_dbt_dwh.continuation import (
    ChangeSpec,
    build_change,
    prepare_change,
    read_journal,
    save_change,
)
from snowflake_dbt_dwh.generator import Settings, build_plan
from snowflake_dbt_dwh.iceberg import IcebergWriter
from snowflake_dbt_dwh.oracle import live_rows


def apply(writer, plan):
    completed = writer.completed(plan)
    for batch, events in plan.batches():
        if batch not in completed:
            writer.write_batch(events)
            writer.mark_complete(plan, batch)


def base_plan(sample_dir, **kwargs):
    return build_plan(
        Settings(
            patients=4, projects=2, days=7, visits=1, sync_minutes=10080, **kwargs
        ),
        sample_dir,
    )


def test_change_has_new_ids_versions_tombstones_and_scoped_cascade(sample_dir):
    base = base_plan(sample_dir, profile="requirements", edge_cases=True)
    spec = ChangeSpec()
    plan = build_change(base, base.source_events, 1, spec)
    assert plan == build_change(base, base.source_events, 1, spec)
    old = {(e.project_id, e.id) for e in base.events if e.row is not None}
    created = [e for e in plan.events if e.scenario == "crud_create"]
    updated = next(e for e in plan.events if e.scenario == "crud_update")
    soft = next(e for e in plan.events if e.scenario == "crud_soft_delete")
    erased = [e for e in plan.events if e.kind == "expunge"]
    assert len(created) == 2
    assert all((e.project_id, e.id) not in old for e in created)
    assert (updated.project_id, updated.id) in old
    assert updated.row["version_id"] not in {
        e.row["version_id"] for e in base.events if e.row
    }
    assert json.loads(soft.row["content"])["meta"]["deleted"] is True
    assert min(e.at for e in plan.events) > max(e.at for e in base.events)
    assert len({e.seq for e in erased}) == len(erased)
    assert {"Patient", "Encounter", "Observation", "Appointment", "Specimen"} <= {
        e.resource_type for e in erased
    }
    expected = plan.expected_rows()
    for event in erased:
        assert all(
            (r["project_id"], r["id"]) != (event.project_id, event.id)
            for r in expected[event.resource_type.lower() + "_history"]
        )
    assert sum(e.resource_type == "Patient" for e in erased) == 1
    assert len(live_rows(expected["patient_history"])) == len(
        live_rows(base.expected_rows()["patient_history"])
    )


def test_two_rounds_retry_after_partial_write_and_config_guards(
    catalog, sample_dir, monkeypatch
):
    base = base_plan(sample_dir)
    namespace = "changes"
    writer = IcebergWriter(catalog, namespace)
    with pytest.raises(ValueError, match="Complete the initial"):
        prepare_change(catalog, namespace, base, 1, ChangeSpec())
    apply(writer, base)
    first_spec = ChangeSpec()
    first = prepare_change(catalog, namespace, base, 1, first_spec)
    save_change(writer, base, first, 1, first_spec, "pending")
    original = writer.mark_complete

    def crash(plan, batch):
        if batch >= 0:
            raise RuntimeError("data committed, checkpoint missing")
        original(plan, batch)

    monkeypatch.setattr(writer, "mark_complete", crash)
    with pytest.raises(RuntimeError, match="checkpoint missing"):
        apply(writer, first)
    with pytest.raises(ValueError, match="previous change"):
        prepare_change(catalog, namespace, base, 2, first_spec)
    # Reopen as a separate invocation; plan comes from the persisted journal,
    # not from the partially mutated sink tables.
    writer = IcebergWriter(catalog, namespace)
    retry = prepare_change(catalog, namespace, base, 1, first_spec)
    assert retry == first
    apply(writer, retry)
    writer.verify(first)
    save_change(writer, base, first, 1, first_spec, "complete")
    snapshots = {
        t: getattr(catalog.load_table(t).current_snapshot(), "snapshot_id", None)
        for t in catalog.list_tables(namespace)
    }
    apply(writer, prepare_change(catalog, namespace, base, 1, first_spec))
    save_change(writer, base, first, 1, first_spec, "pending")
    save_change(writer, base, first, 1, first_spec, "complete")
    assert snapshots == {
        t: getattr(catalog.load_table(t).current_snapshot(), "snapshot_id", None)
        for t in catalog.list_tables(namespace)
    }
    with pytest.raises(ValueError, match="different CRUD counts"):
        prepare_change(
            catalog, namespace, base, 1, replace(first_spec, create_patients=3)
        )
    with pytest.raises(ValueError, match="sequential"):
        prepare_change(catalog, namespace, base, 3, first_spec)
    changed_base = base_plan(sample_dir, seed=43)
    with pytest.raises(ValueError, match="differs"):
        prepare_change(catalog, namespace, changed_base, 2, first_spec)
    # Counts can change for a new ID: old rounds are reconstructed using their
    # own journal specs, rather than the latest command's parameters.
    second_spec = ChangeSpec(
        create_patients=1, update_patients=1, soft_delete_patients=0, expunge_patients=0
    )
    second = prepare_change(catalog, namespace, base, 2, second_spec)
    save_change(writer, base, second, 2, second_spec, "pending")
    apply(writer, second)
    writer.verify(second)
    save_change(writer, base, second, 2, second_spec, "complete")
    assert len(read_journal(catalog, namespace, base.settings.run_id)) == 2
    with pytest.raises(ValueError, match="superseded"):
        prepare_change(catalog, namespace, base, 1, first_spec)
    patient_table = catalog.load_table((namespace, "patient_history"))
    for e in first.events:
        if e.scenario == "crud_update":
            assert patient_table.scan(EqualTo("id", e.id)).count() >= 2


def test_crud_count_validation(sample_dir):
    with pytest.raises(ValueError, match="nonnegative"):
        ChangeSpec(create_patients=-1)
    with pytest.raises(ValueError, match="at least one"):
        ChangeSpec(0, 0, 0, 0)
    base = base_plan(sample_dir)
    with pytest.raises(ValueError, match="Not enough live patients"):
        build_change(base, base.events, 1, ChangeSpec(update_patients=10))


def test_cli_initial_incremental_preview_retry_and_initial_guard(
    catalog, sample_dir, monkeypatch, capsys
):
    import sys

    from snowflake_dbt_dwh.cli import main

    monkeypatch.setattr("snowflake_dbt_dwh.iceberg.open_catalog", lambda _: catalog)
    args = [
        "medplum-synthetic",
        "--sample-dir",
        str(sample_dir),
        "--namespace",
        "cli_changes",
        "--run-id",
        "cli-run",
        "--patients",
        "4",
        "--projects",
        "2",
        "--days",
        "7",
        "--visits",
        "1",
        "--sync-minutes",
        "10080",
        "--verify",
    ]

    def invoke(extra):
        monkeypatch.setattr(sys, "argv", args + extra)
        main()
        return [json.loads(line) for line in capsys.readouterr().out.splitlines()]

    assert invoke(["--mode", "initial"])[-1]["complete"]
    snapshots = {
        t: getattr(catalog.load_table(t).current_snapshot(), "snapshot_id", None)
        for t in catalog.list_tables("cli_changes")
    }
    preview = invoke(["--mode", "incremental", "--change-id", "1", "--dry-run"])
    assert preview[0]["mode"] == "incremental"
    assert preview[0]["event_kinds"]["expunge"] > 0
    assert snapshots == {
        t: getattr(catalog.load_table(t).current_snapshot(), "snapshot_id", None)
        for t in catalog.list_tables("cli_changes")
    }
    output = invoke(["--mode", "incremental", "--change-id", "1"])
    assert output[-1]["complete"]
    assert (
        output[-2]["verified_history_counts"]
        == preview[0]["expected_final_history_counts"]
    )
    retry = invoke(["--mode", "incremental", "--change-id", "1"])
    assert retry[-1]["processed_batches"] == 0
    with pytest.raises(SystemExit) as exc:
        invoke(["--mode", "initial"])
    assert exc.value.code == 1
    assert "already has CRUD changes" in capsys.readouterr().err


def test_requirements_cascade_is_applied_and_verified(catalog, sample_dir):
    base = base_plan(sample_dir, profile="requirements", edge_cases=True)
    writer = IcebergWriter(catalog, "req_changes")
    apply(writer, base)
    spec = ChangeSpec()
    change = prepare_change(catalog, "req_changes", base, 1, spec)
    save_change(writer, base, change, 1, spec, "pending")
    apply(writer, change)
    assert writer.verify(change) == change.expected_counts()
    save_change(writer, base, change, 1, spec, "complete")
    # Shared provider/clinic identities must survive patient erasure.
    assert (
        writer.catalog.load_table(("req_changes", "practitioner_history"))
        .scan()
        .count()
        == 2
    )
