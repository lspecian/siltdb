#!/bin/bash
# Writes warehouse/trino/mor, a format v2 table with position deletes from
# a DELETE and an UPDATE (merge-on-read), with Trino 484. Run from the
# repository root. Trino's answers for the table:
#   count 1350, sum(id) 1012500, sum(amount) 364617.0, 18 rows with amount -1
set -eu
work=$(mktemp -d)
mkdir -p "$work/out"
chmod 777 "$work/out"
cat > "$work/iceberg.properties" <<'EOF'
connector.name=iceberg
iceberg.catalog.type=testing_file_metastore
hive.metastore.catalog.dir=local:///metastore
fs.local.enabled=true
local.location=/out
iceberg.file-format=PARQUET
EOF
docker run -d --name siltdb-trino-fixture \
  -v "$work/iceberg.properties:/etc/trino/catalog/iceberg.properties:ro" \
  -v "$work/out:/out" trinodb/trino:484 >/dev/null
until docker exec siltdb-trino-fixture trino --execute "SELECT 1" >/dev/null 2>&1; do sleep 2; done
docker exec siltdb-trino-fixture trino --execute "
  CREATE SCHEMA iceberg.db WITH (location = 'local:///warehouse/db');
  CREATE TABLE iceberg.db.mor (id BIGINT, kind VARCHAR, amount DOUBLE)
    WITH (format_version = 2, partitioning = ARRAY['kind']);
  INSERT INTO iceberg.db.mor
    SELECT n, CASE n % 3 WHEN 0 THEN 'click' WHEN 1 THEN 'view' ELSE 'buy' END, n * 0.5
    FROM UNNEST(sequence(1, 1000)) AS t(n);
  INSERT INTO iceberg.db.mor SELECT n, 'view', n * 0.25 FROM UNNEST(sequence(1001, 1500)) AS t(n);
  DELETE FROM iceberg.db.mor WHERE id % 10 = 0;
  UPDATE iceberg.db.mor SET amount = -1 WHERE id BETWEEN 100 AND 120;
  SELECT count(*), sum(id), sum(amount), count(*) FILTER (WHERE amount = -1) FROM iceberg.db.mor;"
docker rm -f siltdb-trino-fixture >/dev/null
rm -rf tests/data/iceberg/warehouse/trino/mor
mkdir -p tests/data/iceberg/warehouse/trino
cp -R "$work"/out/warehouse/db/mor-* tests/data/iceberg/warehouse/trino/mor
# Column statistics files: not needed to read the table.
rm -f tests/data/iceberg/warehouse/trino/mor/metadata/*.stats
rm -rf "$work"
