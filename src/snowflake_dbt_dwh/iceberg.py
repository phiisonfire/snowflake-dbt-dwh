"""Iceberg sink with immutable history keys and durable replay guards.

One writer per namespace is required. Commits are atomic per table, not across
tables. A batch is acknowledged only after all its table commits succeed.
"""

from __future__ import annotations

import hashlib
import os
import re
import tomllib
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import And, EqualTo, In, LessThanOrEqual
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from .generator import MODEL_VERSION, Event, Plan
from .oracle import canonical, live_rows
from .source import SourceVersion, normalize

HISTORY_SCHEMA = Schema(
    NestedField(1, "id", StringType(), required=True),
    NestedField(2, "version_id", StringType(), required=True),
    NestedField(3, "content", StringType(), required=True),
    NestedField(4, "last_updated", TimestamptzType(), required=True),
    NestedField(5, "project_id", StringType(), required=True),
    identifier_field_ids=[1, 2, 5],
)
HISTORY_ARROW = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("version_id", pa.string(), nullable=False),
        pa.field("content", pa.string(), nullable=False),
        pa.field("last_updated", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("project_id", pa.string(), nullable=False),
    ]
)
CHECKPOINT_SCHEMA = Schema(
    NestedField(1, "run_id", StringType(), required=True),
    NestedField(2, "batch_id", LongType(), required=True),
    NestedField(3, "plan_hash", StringType(), required=True),
    NestedField(4, "completed_at", TimestamptzType(), required=True),
    identifier_field_ids=[1, 2],
)
CONTROL_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "kind", StringType(), required=True),
    NestedField(3, "resource_type", StringType(), required=True),
    NestedField(4, "project_id", StringType(), required=True),
    NestedField(5, "id", StringType(), required=True),
    NestedField(6, "at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
DELETION_SCHEMA = Schema(
    NestedField(1, "seq", LongType(), required=True),
    NestedField(2, "resource_type", StringType(), required=True),
    NestedField(3, "id", StringType(), required=True),
    NestedField(4, "project_id", StringType(), required=True),
    NestedField(5, "deleted_at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
DELIVERY_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "applied_at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
CASE_SCHEMA = Schema(
    NestedField(1, "case_id", StringType(), required=True),
    NestedField(2, "scenario", StringType(), required=True),
    NestedField(3, "outcome", StringType(), required=True),
    NestedField(4, "resource_type", StringType(), required=True),
    NestedField(5, "at", TimestamptzType(), required=True),
    identifier_field_ids=[1],
)
RECONCILIATION_SCHEMA = Schema(
    NestedField(1, "run_id", StringType(), required=True),
    NestedField(2, "table_name", StringType(), required=True),
    NestedField(3, "project_id", StringType(), required=True),
    NestedField(4, "source_live_count", LongType(), required=True),
    NestedField(5, "warehouse_live_count", LongType(), required=True),
    identifier_field_ids=[1, 2, 3],
)


def open_catalog(config: Path) -> Catalog:
    with config.open("rb") as file:
        properties = tomllib.load(file)["catalog"]
    name = properties.pop("name", "synthetic")

    def expand(value: str) -> str:
        def replace(match: re.Match) -> str:
            key = match.group(1)
            if key not in os.environ or not os.environ[key]:
                raise ValueError(f"Set environment variable {key} required by {config}")
            return os.environ[key]

        return re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", replace, value)

    properties = {
        k: expand(v) if isinstance(v, str) else v for k, v in properties.items()
    }
    if properties.get("type") == "sql":
        uri = properties.get("uri", "")
        if uri.startswith("sqlite:///") and uri != "sqlite:///:memory:":
            Path(uri.removeprefix("sqlite:///")).parent.mkdir(
                parents=True, exist_ok=True
            )
    warehouse = properties.get("warehouse", "")
    if warehouse and "://" not in warehouse:
        path = Path(warehouse).resolve()
        path.mkdir(parents=True, exist_ok=True)
        properties["warehouse"] = path.as_uri()
    if properties.get("type") == "glue":
        if not properties.get("warehouse", "").startswith("s3://"):
            raise ValueError("Glue warehouse must be an s3://bucket/prefix URI")
        # FsspecFileIO supports profile refresh for both Glue and S3.
        properties.setdefault("py-io-impl", "pyiceberg.io.fsspec.FsspecFileIO")
        if os.environ.get("AWS_PROFILE"):
            properties.setdefault("client.profile-name", os.environ["AWS_PROFILE"])
    return load_catalog(name, **properties)


class IcebergWriter:
    def __init__(self, catalog: Catalog, namespace: str):
        if not re.fullmatch(r"[a-z][a-z0-9_]*", namespace):
            raise ValueError("namespace must match [a-z][a-z0-9_]*")
        self.catalog = catalog
        self.namespace = namespace
        self.catalog.create_namespace_if_not_exists(namespace)
        self.checkpoints = self._table("generator_batches", CHECKPOINT_SCHEMA)
        self.controls = self._table("generator_controls", CONTROL_SCHEMA)
        self.deletions = self._table("caremate_warehouse_deletion", DELETION_SCHEMA)
        self.deliveries = self._table("generator_deliveries", DELIVERY_SCHEMA)
        self.cases = self._table("generator_cases", CASE_SCHEMA)
        self.reconciliation_mismatches = []

    def _table(self, name: str, schema: Schema):
        partition = PartitionSpec()
        if schema == HISTORY_SCHEMA:
            partition = PartitionSpec(
                PartitionField(5, 1000, IdentityTransform(), "project"),
                PartitionField(4, 1001, MonthTransform(), "updated_month"),
            )
        table = self.catalog.create_table_if_not_exists(
            (self.namespace, name),
            schema=schema,
            partition_spec=partition,
            properties={"format-version": "2", "synthetic.owner": MODEL_VERSION},
        )
        if table.properties.get("synthetic.owner") != MODEL_VERSION:
            if table.properties.get("synthetic.owner"):
                raise ValueError(
                    "Different generator model: use a fresh v2 namespace; existing data is unchanged"
                )
            raise ValueError(
                f"Refusing to modify non-generator table {self.namespace}.{name}"
            )
        if table.schema() != schema:
            raise ValueError(f"Unexpected schema for {self.namespace}.{name}")
        return table

    def completed(self, plan: Plan) -> set[int]:
        self.checkpoints.refresh()
        rows = (
            self.checkpoints.scan(
                EqualTo("run_id", plan.checkpoint_key or plan.settings.run_id)
            )
            .to_arrow()
            .to_pylist()
        )
        if any(row["plan_hash"] != plan.digest for row in rows):
            raise ValueError(
                "run_id already belongs to a different plan; choose a new run_id"
            )
        if not rows:
            self.mark_complete(plan, -1)
        return {row["batch_id"] for row in rows}

    def mark_complete(self, plan: Plan, batch: int) -> None:
        arrow = pa.Table.from_pylist(
            [
                {
                    "run_id": plan.checkpoint_key or plan.settings.run_id,
                    "batch_id": batch,
                    "plan_hash": plan.digest,
                    "completed_at": datetime.now(UTC),
                }
            ],
            schema=self.checkpoints.schema().as_arrow(),
        )
        self.checkpoints.upsert(
            arrow, join_cols=["run_id", "batch_id"], when_matched_update_all=False
        )

    def write_batch(self, events: list[Event]) -> dict[str, int]:
        for event in events:
            if event.kind not in {
                "append",
                "expunge",
                "purge",
                "reject",
                "excluded",
                "rollback",
                "noop",
            }:
                raise ValueError("unknown source event kind")
            if event.kind in {"expunge", "purge"}:
                UUID(event.project_id)
                if not re.fullmatch(r"[A-Z][A-Za-z0-9]*", event.resource_type):
                    raise ValueError("invalid deletion resource type")
                if event.kind == "expunge":
                    UUID(event.id)
                    if (
                        not isinstance(event.seq, int)
                        or isinstance(event.seq, bool)
                        or not 0 < event.seq < 2**63
                    ):
                        raise ValueError(
                            "expunge requires a positive source deletion sequence"
                        )
                    if (event.deleted_at or event.at).tzinfo is None:
                        raise ValueError("deletion timestamp must include a timezone")
                elif event.cutoff is None or event.cutoff.tzinfo is None:
                    raise ValueError("retention cutoff must include a timezone")
        self.deletions.refresh()
        self.controls.refresh()
        self.deliveries.refresh()
        self.cases.refresh()
        case_rows = [
            {
                "case_id": hashlib.sha256(
                    f"{e.event_id}:{e.kind}:{e.scenario}".encode()
                ).hexdigest(),
                "scenario": e.scenario,
                "outcome": e.kind,
                "resource_type": e.resource_type,
                "at": e.at,
            }
            for e in events
            if e.scenario or e.kind in ("reject", "excluded", "rollback")
        ]
        if case_rows:
            unique_cases = {r["case_id"]: r for r in case_rows}
            self.cases.upsert(
                pa.Table.from_pylist(
                    list(unique_cases.values()), schema=self.cases.schema().as_arrow()
                ),
                join_cols=["case_id"],
                when_matched_update_all=False,
            )
        deletion_rows = {}
        for e in events:
            if e.kind == "expunge":
                if e.seq is None:
                    raise ValueError("expunge requires the source deletion sequence")
                row = {
                    "seq": e.seq,
                    "resource_type": e.resource_type,
                    "id": e.id,
                    "project_id": e.project_id,
                    "deleted_at": e.deleted_at or e.at,
                }
                if e.seq in deletion_rows and deletion_rows[e.seq] != row:
                    raise ValueError("conflicting deletion sequence")
                deletion_rows[e.seq] = row
        if deletion_rows:
            existing = (
                self.deletions.scan(In("seq", list(deletion_rows)))
                .to_arrow()
                .to_pylist()
            )
            if any(deletion_rows[r["seq"]] != r for r in existing):
                raise ValueError(
                    "deletion sequence belongs to a different source event"
                )
            self.deletions.upsert(
                pa.Table.from_pylist(
                    list(deletion_rows.values()),
                    schema=self.deletions.schema().as_arrow(),
                ),
                join_cols=["seq"],
                when_matched_update_all=False,
            )
        # Reconstruct intent from the durable source log, including a lower seq
        # committed after a higher seq. No high-watermark sequence is used.
        controls_to_add = [
            {
                "event_id": f"deletion:{r['seq']}",
                "kind": "expunge",
                "resource_type": r["resource_type"],
                "project_id": r["project_id"],
                "id": r["id"],
                "at": r["deleted_at"],
            }
            for r in self.deletions.scan().to_arrow().to_pylist()
        ]
        controls_to_add += [
            {
                "event_id": e.event_id,
                "kind": "purge",
                "resource_type": e.resource_type,
                "project_id": e.project_id,
                "id": "",
                "at": e.cutoff,
            }
            for e in events
            if e.kind == "purge"
        ]
        if controls_to_add:
            self.controls.upsert(
                pa.Table.from_pylist(
                    controls_to_add, schema=self.controls.schema().as_arrow()
                ),
                join_cols=["event_id"],
                when_matched_update_all=False,
            )
        controls = self.controls.scan().to_arrow().to_pylist()
        acknowledged = set(self.deliveries.scan().to_arrow()["event_id"].to_pylist())
        pending = [c for c in controls if c["event_id"] not in acknowledged]
        by_type: dict[str, list[dict]] = defaultdict(list)
        for event in events:
            if event.kind == "append":
                row = event.row
                assert row is not None
                row = normalize(
                    SourceVersion(
                        event.resource_type,
                        row["id"],
                        row["version_id"],
                        row["content"],
                        row["last_updated"],
                        row["project_id"],
                    )
                )
                if row["project_id"] != event.project_id or row["id"] != event.id:
                    raise ValueError("event and history identity mismatch")
                suppressed = any(
                    c["resource_type"] == event.resource_type
                    and c["project_id"] == event.project_id
                    and (
                        c["kind"] == "expunge"
                        and c["id"] == event.id
                        or c["kind"] == "purge"
                        and row["last_updated"] <= c["at"]
                    )
                    for c in controls
                )
                if not suppressed:
                    by_type[event.resource_type].append(row)
        resource_types = set(by_type) | {c["resource_type"] for c in pending}
        inserted = {}
        for resource in sorted(resource_types):
            table = self._table(resource.lower() + "_history", HISTORY_SCHEMA)
            for control in pending:
                if control["resource_type"] != resource:
                    continue
                expression = EqualTo("project_id", control["project_id"])
                expression = (
                    And(expression, EqualTo("id", control["id"]))
                    if control["kind"] == "expunge"
                    else And(expression, LessThanOrEqual("last_updated", control["at"]))
                )
                table.delete(expression)
            rows = by_type.get(resource, [])
            # Duplicate deliveries can occur inside a batch as well as across jobs.
            unique = {}
            for row in rows:
                key = (row["project_id"], row["id"], row["version_id"])
                if key in unique and canonical(unique[key]) != canonical(row):
                    raise ValueError("conflicting immutable history version")
                unique[key] = row
            if unique:
                existing = (
                    table.scan(
                        In("version_id", [r["version_id"] for r in unique.values()])
                    )
                    .to_arrow()
                    .to_pylist()
                )
                if any(
                    (r["project_id"], r["id"], r["version_id"]) in unique
                    and canonical(r)
                    != canonical(unique[(r["project_id"], r["id"], r["version_id"])])
                    for r in existing
                ):
                    raise ValueError("conflicting immutable history version")
                arrow = pa.Table.from_pylist(
                    list(unique.values()), schema=HISTORY_ARROW
                )
                result = table.upsert(
                    arrow,
                    join_cols=["project_id", "id", "version_id"],
                    when_matched_update_all=False,
                )
                inserted[resource.lower() + "_history"] = result.rows_inserted
        if pending:
            self.deliveries.upsert(
                pa.Table.from_pylist(
                    [
                        {"event_id": c["event_id"], "applied_at": datetime.now(UTC)}
                        for c in pending
                    ],
                    schema=self.deliveries.schema().as_arrow(),
                ),
                join_cols=["event_id"],
                when_matched_update_all=False,
            )
        return inserted

    def counts(self) -> dict[str, int]:
        return {
            ident[-1]: self.catalog.load_table(ident).scan().count()
            for ident in sorted(self.catalog.list_tables(self.namespace))
            if ident[-1].endswith("_history")
        }

    def verify(self, plan: Plan) -> dict[str, int]:
        """Verify this run only, so distinct run IDs may share a namespace."""
        self.deletions.refresh()
        self.deliveries.refresh()
        expected = plan.expected_rows()
        source = plan.source_events if plan.source_events is not None else plan.events
        project_ids = sorted({e.project_id for e in source})
        actual = {}
        for table_name in expected:
            table = self.catalog.load_table((self.namespace, table_name))
            rows = table.scan(In("project_id", project_ids)).to_arrow().to_pylist()
            if sorted(map(canonical, rows)) != sorted(
                map(canonical, expected[table_name])
            ):
                raise ValueError(f"History identity/content mismatch in {table_name}")
            if sorted(map(canonical, live_rows(rows))) != sorted(
                map(canonical, live_rows(expected[table_name]))
            ):
                raise ValueError(f"Current-state mismatch in {table_name}")
            actual[table_name] = len(rows)
        expected_deletions = {
            e.seq: {
                "seq": e.seq,
                "resource_type": e.resource_type,
                "id": e.id,
                "project_id": e.project_id,
                "deleted_at": e.deleted_at or e.at,
            }
            for e in source
            if e.kind == "expunge"
        }
        found = {
            r["seq"]: r
            for r in self.deletions.scan(In("project_id", project_ids))
            .to_arrow()
            .to_pylist()
        }
        if found != expected_deletions:
            raise ValueError("Deletion feed mismatch")
        acks = set(self.deliveries.scan().to_arrow()["event_id"].to_pylist())
        if any(f"deletion:{seq}" not in acks for seq in found):
            raise ValueError("Unacknowledged deletion")
        # Report main-table/live-history drift separately. Retention can remove
        # the latest history row while a main row still exists at the source.
        from .oracle import expected_rows

        source_main = expected_rows([e for e in source if e.kind != "purge"])
        reconciliation = self._table("generator_reconciliation", RECONCILIATION_SCHEMA)
        rows = []
        for name in expected:
            for project in project_ids:
                rows.append(
                    {
                        "run_id": plan.settings.run_id,
                        "table_name": name,
                        "project_id": project,
                        "source_live_count": sum(
                            r["project_id"] == project
                            for r in live_rows(source_main.get(name, []))
                        ),
                        "warehouse_live_count": sum(
                            r["project_id"] == project
                            for r in live_rows(expected[name])
                        ),
                    }
                )
        if rows:
            reconciliation.upsert(
                pa.Table.from_pylist(rows, schema=reconciliation.schema().as_arrow()),
                join_cols=["run_id", "table_name", "project_id"],
            )
        self.reconciliation_mismatches = [
            {
                **row,
                "relative_difference": abs(
                    row["source_live_count"] - row["warehouse_live_count"]
                )
                / max(row["source_live_count"], 1),
            }
            for row in rows
            if abs(row["source_live_count"] - row["warehouse_live_count"])
            / max(row["source_live_count"], 1)
            > 0.001
        ]
        return actual
