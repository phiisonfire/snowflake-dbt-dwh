"""Iceberg sink with immutable history keys and durable replay guards.

One writer per namespace is required. Commits are atomic per table, not across
tables. A batch is acknowledged only after all its table commits succeed.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import And, EqualTo, In, LessThanOrEqual
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform, MonthTransform
from pyiceberg.types import LongType, NestedField, StringType, TimestamptzType

from .generator import MODEL_VERSION, Event, Plan, is_destroy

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
            raise ValueError(
                f"Refusing to modify non-generator table {self.namespace}.{name}"
            )
        if table.schema() != schema:
            raise ValueError(f"Unexpected schema for {self.namespace}.{name}")
        return table

    def completed(self, plan: Plan) -> set[int]:
        self.checkpoints.refresh()
        rows = (
            self.checkpoints.scan(EqualTo("run_id", plan.settings.run_id))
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
                    "run_id": plan.settings.run_id,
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
        destructive = [e for e in events if e.kind in ("expunge", "purge")]
        if destructive:
            # Persist intent before any data mutation. A partial batch can then be
            # retried without ever re-inserting a resource scheduled for erasure.
            arrow = pa.Table.from_pylist(
                [
                    {
                        "event_id": e.event_id,
                        "kind": e.kind,
                        "resource_type": e.resource_type,
                        "project_id": e.project_id,
                        "id": e.id,
                        "at": e.cutoff if e.kind == "purge" else e.at,
                    }
                    for e in destructive
                ],
                schema=self.controls.schema().as_arrow(),
            )
            self.controls.upsert(
                arrow, join_cols=["event_id"], when_matched_update_all=False
            )
        self.controls.refresh()
        controls = self.controls.scan().to_arrow().to_pylist()
        by_type: dict[str, list[dict]] = defaultdict(list)
        for event in events:
            if event.kind == "append":
                row = event.row
                assert row is not None
                suppressed = any(
                    c["resource_type"] == event.resource_type
                    and c["project_id"] == event.project_id
                    and (
                        c["kind"] == "expunge"
                        and c["id"] == event.id
                        and not is_destroy(row)
                        or c["kind"] == "purge"
                        and row["last_updated"] <= c["at"]
                    )
                    for c in controls
                )
                if not suppressed:
                    by_type[event.resource_type].append(row)
        resource_types = set(by_type) | {e.resource_type for e in destructive}
        inserted = {}
        for resource in sorted(resource_types):
            table = self._table(resource.lower() + "_history", HISTORY_SCHEMA)
            # Delete first. The subsequent append only contains allowed payloads
            # (and an optional minimal destroy marker).
            for event in destructive:
                if event.resource_type != resource:
                    continue
                expression = EqualTo("project_id", event.project_id)
                expression = (
                    And(expression, EqualTo("id", event.id))
                    if event.kind == "expunge"
                    else And(expression, LessThanOrEqual("last_updated", event.cutoff))
                )
                table.delete(expression)
            rows = by_type.get(resource, [])
            # Duplicate deliveries can occur inside a batch as well as across jobs.
            unique = {(r["project_id"], r["id"], r["version_id"]): r for r in rows}
            if unique:
                arrow = pa.Table.from_pylist(
                    list(unique.values()), schema=HISTORY_ARROW
                )
                result = table.upsert(
                    arrow,
                    join_cols=["project_id", "id", "version_id"],
                    when_matched_update_all=False,
                )
                inserted[resource.lower() + "_history"] = result.rows_inserted
        return inserted

    def counts(self) -> dict[str, int]:
        return {
            ident[-1]: self.catalog.load_table(ident).scan().count()
            for ident in sorted(self.catalog.list_tables(self.namespace))
            if ident[-1].endswith("_history")
        }

    def verify(self, plan: Plan) -> dict[str, int]:
        """Verify this run only, so distinct run IDs may share a namespace."""
        expected = plan.expected_counts()
        project_ids = sorted({e.project_id for e in plan.events})
        actual = {}
        for table_name in expected:
            table = self.catalog.load_table((self.namespace, table_name))
            actual[table_name] = table.scan(In("project_id", project_ids)).count()
        if actual != expected:
            raise ValueError(
                f"History count mismatch: expected={expected}, actual={actual}"
            )
        return actual
