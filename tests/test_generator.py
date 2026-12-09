import json
import sys
from collections import defaultdict
from dataclasses import replace
from datetime import datetime

import pytest

from snowflake_dbt_dwh.generator import Settings, build_plan


def test_seed_metadata_and_tenant_references(sample_dir):
    settings = Settings(patients=4, projects=2, days=7, visits=2)
    plan = build_plan(settings, sample_dir)
    assert plan == build_plan(settings, sample_dir)
    assert plan.digest != build_plan(replace(settings, seed=43), sample_dir).digest
    identities = {(e.project_id, e.resource_type, e.id) for e in plan.events}
    history = defaultdict(list)

    def check_refs(value, project):
        if isinstance(value, dict):
            if "reference" in value:
                resource, identifier = value["reference"].split("/")
                assert (project, resource, identifier) in identities
            for child in value.values():
                check_refs(child, project)
        elif isinstance(value, list):
            for child in value:
                check_refs(child, project)

    for event in plan.events:
        body = json.loads(event.row["content"])
        assert body["id"] == event.row["id"]
        assert body["meta"]["versionId"] == event.row["version_id"]
        assert body["meta"]["project"] == event.project_id
        assert (
            datetime.fromisoformat(body["meta"]["lastUpdated"])
            == event.row["last_updated"]
        )
        check_refs(body, event.project_id)
        history[(event.resource_type, event.id)].append(body)
    assert any(
        [v["status"] for v in values] == ["in-progress", "finished"]
        for (resource, _), values in history.items()
        if resource == "Encounter"
    )
    assert len({e.id for e in plan.events if e.resource_type == "Patient"}) == 4


def test_longitudinal_measurements_stay_together(sample_dir):
    plan = build_plan(Settings(patients=2, projects=1, days=7, visits=3), sample_dir)
    encounters = defaultdict(dict)
    for event in plan.events:
        if event.resource_type == "Observation":
            body = json.loads(event.row["content"])
            encounters[body["encounter"]["reference"]][
                body["code"]["coding"][0]["code"]
            ] = body["valueQuantity"]
    assert len(encounters) == 6
    for values in encounters.values():
        assert values["8302-2"] == {"value": 170, "unit": "cm"}
        assert values["29463-7"]["value"] in (70, 71, 72)


def test_cli_dry_run_builds_requirements_plan(sample_dir, monkeypatch, capsys):
    from snowflake_dbt_dwh.cli import main

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "medplum-synthetic",
            "--sample-dir",
            str(sample_dir),
            "--patients",
            "4",
            "--days",
            "7",
            "--visits",
            "1",
            "--profile",
            "requirements",
            "--edge-cases",
            "--sync-minutes",
            "60",
            "--dry-run",
        ],
    )
    main()
    summary = json.loads(capsys.readouterr().out)
    plan = build_plan(
        Settings(
            patients=4,
            days=7,
            visits=1,
            profile="requirements",
            edge_cases=True,
            sync_minutes=60,
        ),
        sample_dir,
    )
    assert summary["plan_hash"] == plan.digest
    assert summary["events"] == len(plan.events)
    assert summary["batches"] == len(plan.batches())
    assert summary["expected_final_history_counts"] == plan.expected_counts()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"start": "2026-01-01"},
        {"patients": 0},
        {"projects": 101},
        {"days": 2},
        {"visits": 100},
        {"sync_minutes": 0},
        {"clinics_per_project": 0},
    ],
)
def test_invalid_settings(kwargs):
    with pytest.raises(ValueError):
        Settings(**kwargs)
