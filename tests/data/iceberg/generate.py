"""Writes the Iceberg tables siltdb's tests read, with pyiceberg.

    docker run --rm -v "$PWD/tests/data/iceberg:/out" -v "$PWD/tests/data/iceberg/generate.py:/generate.py:ro" \
      python:3.13-slim sh -c "pip install -q 'pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]==0.12.0' && python /generate.py"

The metadata records the tables under /out/warehouse; siltdb finds their
files where they are now. Tables:
  db.events      format v2, partitioned by day(ts) and identity(kind),
                 three appends (three snapshots)
  db.events_v1   format v1, unpartitioned, two appends
  db.renamed     a column renamed after the first append
  db.deleted     an append, then a delete (pyiceberg rewrites files)
"""
import datetime
import json
import os

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    DoubleType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)

WAREHOUSE = "/out/warehouse"
os.makedirs(WAREHOUSE, exist_ok=True)
catalog = SqlCatalog(
    "local",
    uri=f"sqlite:///{WAREHOUSE}/catalog.db",
    warehouse=f"file://{WAREHOUSE}",
)
catalog.create_namespace_if_not_exists("db")

schema = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "kind", StringType(), required=False),
    NestedField(3, "ts", TimestampType(), required=False),
    NestedField(4, "amount", DoubleType(), required=False),
)
arrow_schema = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("kind", pa.string()),
        pa.field("ts", pa.timestamp("us")),
        pa.field("amount", pa.float64()),
    ]
)


def rows(start, count):
    base = datetime.datetime(2024, 1, 1)
    return pa.Table.from_pylist(
        [
            {
                "id": i,
                "kind": ["click", "view", "buy"][i % 3],
                "ts": base + datetime.timedelta(hours=i),
                "amount": None if i % 10 == 0 else i * 0.5,
            }
            for i in range(start, start + count)
        ],
        schema=arrow_schema,
    )


spec = PartitionSpec(
    PartitionField(source_id=3, field_id=1000, transform=DayTransform(), name="ts_day"),
    PartitionField(source_id=2, field_id=1001, transform=IdentityTransform(), name="kind"),
)
events = catalog.create_table("db.events", schema=schema, partition_spec=spec)
for start in (0, 20, 40):
    events.append(rows(start, 20))

v1 = catalog.create_table(
    "db.events_v1", schema=schema, properties={"format-version": "1"}
)
v1.append(rows(0, 50))
v1.append(rows(50, 50))

renamed = catalog.create_table("db.renamed", schema=schema)
renamed.append(rows(0, 10))
with renamed.update_schema() as update:
    update.rename_column("amount", "price")
renamed.append(
    rows(10, 10).rename_columns(["id", "kind", "ts", "price"])
)

deleted = catalog.create_table("db.deleted", schema=schema)
deleted.append(rows(0, 30))
deleted.delete("kind = 'buy'")

for name in ("events", "events_v1", "renamed", "deleted"):
    table = catalog.load_table(f"db.{name}")
    print(name, table.metadata_location, len(table.scan().to_arrow()), "rows")
    print("  snapshots:", [s.snapshot_id for s in table.metadata.snapshots])

# The expected answers, from pyiceberg itself.
expected = {}
t = catalog.load_table("db.events").scan().to_arrow()
expected["events"] = {
    "count": len(t),
    "sum_id": sum(t["id"].to_pylist()),
    "buy": sum(1 for k in t["kind"].to_pylist() if k == "buy"),
}
t = catalog.load_table("db.renamed").scan().to_arrow()
expected["renamed_price_sum"] = sum(p for p in t["price"].to_pylist() if p is not None)
expected["deleted_count"] = len(catalog.load_table("db.deleted").scan().to_arrow())
print(json.dumps(expected))
os.remove(f"{WAREHOUSE}/catalog.db")
