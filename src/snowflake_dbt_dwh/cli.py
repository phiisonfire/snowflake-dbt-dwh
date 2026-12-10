"""Command-line job; scheduler invocation and accelerated replay use the same path."""

from __future__ import annotations

import argparse
import json
import logging
import time
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from .generator import Settings, build_plan


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate Medplum-shaped synthetic Iceberg histories"
    )
    parser.add_argument(
        "--sample-dir", type=Path, default=Path("data/Medplum_Synthetic_Data_Sample")
    )
    parser.add_argument(
        "--catalog-config", type=Path, default=Path("configs/catalog.local.toml")
    )
    parser.add_argument("--namespace", default="medplum_synthetic")
    parser.add_argument("--mode", choices=("initial", "incremental"), default="initial")
    parser.add_argument(
        "--change-id",
        type=int,
        help="Sequential CRUD round: 1, 2, ...; same ID retries",
    )
    for name, default in (
        ("create-patients", 2),
        ("update-patients", 1),
        ("soft-delete-patients", 1),
        ("expunge-patients", 1),
    ):
        parser.add_argument("--" + name, type=int, default=default)
    for name, default in (
        ("run-id", "demo-v1"),
        ("start", "2026-01-01T00:00:00+00:00"),
    ):
        parser.add_argument("--" + name, default=default)
    for name, default in (
        ("seed", 42),
        ("patients", 100),
        ("projects", 2),
        ("days", 30),
        ("visits", 3),
        ("sync-minutes", 1440),
        ("clinics-per-project", 2),
    ):
        parser.add_argument("--" + name, type=int, default=default)
    parser.add_argument("--edge-cases", action="store_true")
    parser.add_argument("--profile", choices=("core", "requirements"), default="core")
    parser.add_argument(
        "--include-types",
        type=lambda s: tuple(v.strip() for v in s.split(",") if v.strip()),
        default=(),
    )
    parser.add_argument(
        "--exclude-types",
        type=lambda s: tuple(v.strip() for v in s.split(",") if v.strip()),
        default=(),
    )
    parser.add_argument("--backfill-start")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview only; initial is offline, incremental reads catalog without writing",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        help="Process this many pending batches, then exit; rerun to resume",
    )
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=0,
        help="Wall-clock delay between sync batches",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Check final per-run history counts after completion",
    )
    args = parser.parse_args()
    if args.max_batches is not None and args.max_batches < 1:
        parser.error("--max-batches must be positive")
    if args.sleep_seconds < 0:
        parser.error("--sleep-seconds cannot be negative")
    if args.mode == "incremental" and (args.change_id is None or args.change_id < 1):
        parser.error("--mode incremental requires positive --change-id")
    if args.mode == "initial" and args.change_id is not None:
        parser.error("--change-id requires --mode incremental")
    logging.basicConfig(level=logging.WARNING)
    try:
        settings = Settings(
            **{k: getattr(args, k) for k in Settings.__dataclass_fields__}
        )
        plan = build_plan(settings, args.sample_dir)
        base = plan
        catalog = None
        spec = None
        if args.mode == "incremental":
            from .continuation import ChangeSpec, prepare_change
            from .iceberg import open_catalog

            spec = ChangeSpec(
                args.create_patients,
                args.update_patients,
                args.soft_delete_patients,
                args.expunge_patients,
            )
            catalog = open_catalog(args.catalog_config)
            plan = prepare_change(catalog, args.namespace, base, args.change_id, spec)
        batches = plan.batches()
        summary = {
            "run": asdict(settings),
            "plan_hash": plan.digest,
            "events": len(plan.events),
            "batches": len(batches),
            "expected_final_history_counts": plan.expected_counts(),
            "event_kinds": dict(Counter(e.kind for e in plan.events)),
            "mode": args.mode,
            "change_id": args.change_id,
            "changes": asdict(spec) if spec is not None else None,
        }
        print(json.dumps(summary, sort_keys=True), flush=True)
        if args.dry_run:
            return
        from .iceberg import IcebergWriter, open_catalog

        if catalog is None:
            catalog = open_catalog(args.catalog_config)
        from .continuation import read_journal, save_change

        if args.mode == "initial" and read_journal(
            catalog, args.namespace, settings.run_id
        ):
            raise ValueError(
                "Run already has CRUD changes; use --mode incremental with the latest --change-id"
            )
        writer = IcebergWriter(catalog, args.namespace)
        if spec is not None:
            save_change(writer, base, plan, args.change_id, spec, "pending")
        completed = writer.completed(plan)
        processed = 0
        for batch, events in batches:
            if batch in completed:
                continue
            started = time.monotonic()
            counts = writer.write_batch(events)
            writer.mark_complete(plan, batch)
            completed.add(batch)
            processed += 1
            print(
                json.dumps(
                    {
                        "batch": batch,
                        "inserted": counts,
                        "duration_seconds": round(time.monotonic() - started, 3),
                        "outcome": "complete",
                    }
                ),
                flush=True,
            )
            if args.max_batches is not None and processed >= args.max_batches:
                break
            if args.sleep_seconds:
                time.sleep(args.sleep_seconds)
        finished = all(batch in completed for batch, _ in batches)
        if args.verify and finished:
            verified = writer.verify(plan)
            print(
                json.dumps(
                    {
                        "verified_history_counts": verified,
                        "reconciliation_mismatches": writer.reconciliation_mismatches,
                    }
                ),
                flush=True,
            )
        if spec is not None and finished:
            save_change(writer, base, plan, args.change_id, spec, "complete")
        print(
            json.dumps({"complete": finished, "processed_batches": processed}),
            flush=True,
        )
    except (ValueError, FileNotFoundError) as exc:
        parser.exit(1, f"error: {exc}\n")
