"""Writes db.equality: see generate.sh, which runs this and fix.py."""
import os, pyarrow as pa, pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, StringType, NestedField
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.typedef import Record

W = "/out/warehouse"
os.makedirs(W, exist_ok=True)
catalog = SqlCatalog("local", uri=f"sqlite:///{W}/catalog.db", warehouse=f"file://{W}")
catalog.create_namespace_if_not_exists("db")
schema = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "kind", StringType(), required=False),
    NestedField(3, "v", LongType(), required=False),
)
arrow = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("kind", pa.string()), pa.field("v", pa.int64())])
def rows(ids):
    return pa.Table.from_pylist([{"id": i, "kind": ["click", "view", "buy"][i % 3], "v": None if i % 10 == 0 else i} for i in ids], schema=arrow)

t = catalog.create_table("db.equality", schema=schema)
t.append(rows(range(30)))

def delete_file(name, table, ids):
    path = f"{W}/db/equality/data/{name}.parquet"
    fields = [pa.field(f.name, f.type, nullable=f.nullable, metadata={b"PARQUET:field_id": str(i).encode()}) for f, i in zip(table.schema, ids)]
    table = table.cast(pa.schema(fields))
    pq.write_table(table, path)
    return DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES, file_path=f"file://{path}", file_format=FileFormat.PARQUET,
        partition=Record(), record_count=len(table), file_size_in_bytes=os.path.getsize(path),
        equality_ids=ids, spec_id=0)

d1 = delete_file("eq-id", pa.table({"id": pa.array([3, 7], pa.int64())}), [1])
d2 = delete_file("eq-kind-v", pa.table({"kind": pa.array(["buy", "click"]), "v": pa.array([5, None], pa.int64())}), [2, 3])
t = catalog.load_table("db.equality")
with t.transaction() as tx:
    with tx.update_snapshot().fast_append() as fa:
        fa.append_data_file(d1)
        fa.append_data_file(d2)
t = catalog.load_table("db.equality")
t.append(rows([3, 100, 101, 102, 103, 104]))
print(t.metadata_location)
os.remove(f"{W}/catalog.db")
