"""Turns what generate.py wrote into what a Java Iceberg writer writes."""
# Marks the manifest holding the equality-delete files as a delete manifest
# (content 1), as a real writer would have written it.
import glob, os, fastavro
root = "/out/warehouse/db/equality/metadata"
delete_manifests = set()
for path in glob.glob(f"{root}/*-m*.avro"):
    with open(path, "rb") as f:
        reader = fastavro.reader(f)
        schema, meta = reader.writer_schema, dict(reader.metadata)
        records = list(reader)
    # pyiceberg writes equality_ids as longs; the spec, and Java, say int.
    def as_int(node):
        if isinstance(node, dict):
            if node.get("name") == "equality_ids":
                node["type"] = ["null", {"type": "array", "element-id": 136, "items": "int"}]
            for value in node.values():
                as_int(value)
        elif isinstance(node, list):
            for value in node:
                as_int(value)
    as_int(schema)
    if all(r["data_file"]["content"] == 2 for r in records):
        delete_manifests.add(path.split("/")[-1])
        meta["content"] = "deletes"
    meta.pop("avro.schema", None); meta.pop("avro.codec", None)
    with open(path, "wb") as f:
        fastavro.writer(f, schema, records, metadata=meta)
for path in glob.glob(f"{root}/snap-*.avro"):
    with open(path, "rb") as f:
        reader = fastavro.reader(f)
        schema, meta = reader.writer_schema, dict(reader.metadata)
        records = list(reader)
    for r in records:
        name = r["manifest_path"].split("/")[-1]
        if name in delete_manifests:
            r["content"] = 1
        r["manifest_length"] = os.path.getsize(f"{root}/{name}")
    meta.pop("avro.schema", None); meta.pop("avro.codec", None)
    with open(path, "wb") as f:
        fastavro.writer(f, schema, records, metadata=meta)
print("delete manifests:", delete_manifests)
