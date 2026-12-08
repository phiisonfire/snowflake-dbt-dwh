"""Reference results from source facts, independent of Iceberg write/ACK logic."""

from __future__ import annotations

import json
from collections import defaultdict


def expected_rows(events) -> dict[str, list[dict]]:
    versions = defaultdict(dict)
    erased = set()
    cutoffs = {}
    for event in events:
        table = event.resource_type.lower() + "_history"
        if event.kind == "append":
            row = event.row
            versions[table][(row["project_id"], row["id"], row["version_id"])] = row
        elif event.kind == "expunge":
            erased.add((table, event.project_id, event.id))
            versions.setdefault(table, {})
        elif event.kind == "purge":
            key = (table, event.project_id)
            cutoffs[key] = max(cutoffs.get(key, event.cutoff), event.cutoff)
            versions.setdefault(table, {})
    result = {}
    for table, rows in versions.items():
        result[table] = [
            r
            for r in rows.values()
            if (table, r["project_id"], r["id"]) not in erased
            and (
                (table, r["project_id"]) not in cutoffs
                or r["last_updated"] > cutoffs[(table, r["project_id"])]
            )
        ]
    return dict(sorted(result.items()))


def canonical(row: dict) -> tuple:
    return (
        row["project_id"],
        row["id"],
        row["version_id"],
        row["last_updated"],
        json.dumps(json.loads(row["content"]), sort_keys=True, separators=(",", ":")),
    )


def live_rows(rows):
    latest = {}
    for row in rows:
        key = (row["project_id"], row["id"])
        previous = latest.get(key)
        if previous is None or row["last_updated"] > previous["last_updated"]:
            latest[key] = row
        elif (
            row["last_updated"] == previous["last_updated"]
            and row["version_id"] != previous["version_id"]
        ):
            raise ValueError(
                "ambiguous source order: equal timestamps require a source revision"
            )
    return [
        r
        for r in latest.values()
        if not json.loads(r["content"]).get("meta", {}).get("deleted", False)
    ]
