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
        ("overlap-minutes", 10),
        ("lag-minutes", 2),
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
    parser.add_argument("--simulate-windows", action="store_true")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build/validate plan without catalog or AWS access",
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
    logging.basicConfig(level=logging.WARNING)
    try:
        settings = Settings(
            **{k: getattr(args, k) for k in Settings.__dataclass_fields__}
        )
        plan = build_plan(settings, args.sample_dir)
        batches = plan.batches()
        summary = {
            "run": asdict(settings),
            "plan_hash": plan.digest,
            "events": len(plan.events),
            "batches": len(batches),
            "expected_final_history_counts": plan.expected_counts(),
            "event_kinds": dict(Counter(e.kind for e in plan.events)),
        }
        print(json.dumps(summary, sort_keys=True), flush=True)
        if args.dry_run:
            return
        from .iceberg import IcebergWriter, open_catalog

        writer = IcebergWriter(open_catalog(args.catalog_config), args.namespace)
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
        print(
            json.dumps({"complete": finished, "processed_batches": processed}),
            flush=True,
        )
    except (ValueError, FileNotFoundError) as exc:
        parser.exit(1, f"error: {exc}\n")
