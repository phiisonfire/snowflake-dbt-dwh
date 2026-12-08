"""Finite read-replica/window simulation with nightly reconciliation recovery."""

from dataclasses import replace
from datetime import timedelta

from .source import extract_window


def window_deliveries(events, settings):
    start = settings.start_time
    step = timedelta(minutes=settings.sync_minutes)
    lag = timedelta(minutes=settings.lag_minutes)
    overlap = timedelta(minutes=settings.overlap_minutes)
    end = max(e.at for e in events) + lag + step
    clock = start + step
    watermark = start - timedelta(microseconds=1)
    if settings.backfill_start:
        from datetime import datetime

        watermark = datetime.fromisoformat(settings.backfill_start) - timedelta(
            microseconds=1
        )
    delivered = set()
    sent_controls = set()
    output = []
    while clock <= end + step:
        upper = clock - lag
        visible = [e for e in events if e.at <= clock]
        erased = {
            (e.resource_type, e.project_id, e.id)
            for e in visible
            if e.kind == "expunge"
        }
        cutoffs = {}
        for e in visible:
            if e.kind == "purge":
                key = (e.resource_type, e.project_id)
                cutoffs[key] = max(cutoffs.get(key, e.cutoff), e.cutoff)

        def surviving(event, erased=erased, cutoffs=cutoffs):
            key = (event.resource_type, event.project_id)
            return (*key, event.id) not in erased and (
                key not in cutoffs or event.row["last_updated"] > cutoffs[key]
            )

        candidates = extract_window(events, watermark - overlap, upper, clock)
        for event in candidates:
            if surviving(event):
                output.append(replace(event, at=clock))
                delivered.add(event.event_id)
        # Scan all committed controls, not seq > MAX(seq). Lower seq can commit later.
        for event in visible:
            if event.kind != "append" and event.event_id not in sent_controls:
                output.append(replace(event, at=clock))
                sent_controls.add(event.event_id)
        # A late transaction outside the overlap is recovered by explicit
        # reconciliation, not silently treated as a successful incremental read.
        if clock.date() != (clock - step).date() or clock >= end:
            for event in visible:
                if (
                    event.kind == "append"
                    and event.event_id not in delivered
                    and event.row["last_updated"] <= upper
                    and surviving(event)
                ):
                    output.append(
                        replace(event, at=clock, scenario="reconciliation_backfill")
                    )
                    delivered.add(event.event_id)
        watermark = upper
        clock += step
    return sorted(output, key=lambda e: e.at)
