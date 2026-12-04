"""Writes tables through a REST catalog, for check.sh."""
import pyarrow as pa
from pyiceberg.catalog import load_catalog
cat = load_catalog("rest", **{"type": "rest", "uri": "http://rest:8181", "s3.endpoint": "http://weed:8333",
    "s3.access-key-id": "any", "s3.secret-access-key": "any", "s3.region": "us-east-1", "s3.path-style-access": "true"})
cat.create_namespace_if_not_exists("db")
cat.create_namespace_if_not_exists(("db", "nested"))
t = pa.table({"id": pa.array(range(1000), pa.int64()), "kind": pa.array([["a", "b", "c"][i % 3] for i in range(1000)])})
tbl = cat.create_table("db.events", schema=t.schema)
tbl.append(t)
tbl.append(t)
tbl.delete("kind = 'c'")
with tbl.update_schema() as u:
    u.rename_column("kind", "label")
n = cat.create_table(("db", "nested", "small"), schema=t.schema)
n.append(t.slice(0, 10))
s = cat.load_table("db.events").scan().to_arrow()
print("pyiceberg:", len(s), sum(s["id"].to_pylist()), s.column_names)
