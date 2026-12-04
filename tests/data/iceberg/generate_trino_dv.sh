#!/bin/bash
# Writes warehouse/trino/dv, a format v3 table whose deletes are deletion
# vectors (Puffin), with Trino 484: two inserts into three partitions, a
# DELETE, a second DELETE over the same files (whose vectors replace the
# first ones) and an UPDATE. Run from the repository root.
set -eu
work=$(mktemp -d)
mkdir -p "$work/out"
chmod 777 "$work/out"
cat > "$work/iceberg.properties" <<'PROPERTIES'
connector.name=iceberg
iceberg.catalog.type=testing_file_metastore
hive.metastore.catalog.dir=local:///metastore
fs.local.enabled=true
local.location=/out
iceberg.file-format=PARQUET
PROPERTIES
docker run -d --name siltdb-trino-dv-fixture \
  -v "$work/iceberg.properties:/etc/trino/catalog/iceberg.properties:ro" \
  -v "$work/out:/out" trinodb/trino:484 >/dev/null
until docker exec siltdb-trino-dv-fixture trino --execute "SHOW CATALOGS" 2>/dev/null | grep -q iceberg; do
  sleep 2
done
docker exec siltdb-trino-dv-fixture trino --execute "
  CREATE SCHEMA iceberg.db WITH (location = 'local:///warehouse/db');
  CREATE TABLE iceberg.db.dv (id BIGINT, kind VARCHAR, amount DOUBLE)
    WITH (format_version = 3, partitioning = ARRAY['kind']);
  INSERT INTO iceberg.db.dv
    SELECT n, CASE n % 3 WHEN 0 THEN 'click' WHEN 1 THEN 'view' ELSE 'buy' END, n * 0.5
    FROM UNNEST(sequence(1, 3000)) AS t(n);
  INSERT INTO iceberg.db.dv SELECT n, 'view', n * 0.25 FROM UNNEST(sequence(3001, 4000)) AS t(n);
  DELETE FROM iceberg.db.dv WHERE id % 7 = 0;
  DELETE FROM iceberg.db.dv WHERE id % 11 = 0 AND id < 3000;
  UPDATE iceberg.db.dv SET amount = -1 WHERE id BETWEEN 100 AND 130;
  SELECT count(*), sum(id), sum(amount), count(*) FILTER (WHERE amount = -1) FROM iceberg.db.dv;"
docker rm -f siltdb-trino-dv-fixture >/dev/null
rm -rf tests/data/iceberg/warehouse/trino/dv
mkdir -p tests/data/iceberg/warehouse/trino
cp -R "$work"/out/warehouse/db/dv-* tests/data/iceberg/warehouse/trino/dv
# Column statistics files: not needed to read the table.
rm -f tests/data/iceberg/warehouse/trino/dv/metadata/*.stats
rm -rf "$work"
