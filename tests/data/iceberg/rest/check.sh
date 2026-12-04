#!/bin/bash
# Checks siltdb against Apache's REST catalog image, with SeaweedFS for
# storage: pyiceberg writes tables through the catalog (write.py), then
# siltdb reads them through it. Needs Docker and a built target/debug/siltdb.
# pyiceberg's answer for db.events: 1334 rows, sum(id) 666000.
set -u
cd "$(dirname "$0")"
repo=$(cd ../../../.. && pwd)
work=$(mktemp -d)
docker rm -f silt-rest silt-rest-weed >/dev/null 2>&1; docker network rm silt-rest-net >/dev/null 2>&1
docker network create silt-rest-net >/dev/null
docker run -d --name silt-rest-weed --network silt-rest-net --network-alias weed -p 18333:8333 chrislusf/seaweedfs:latest server -s3 -dir=/data >/dev/null
for _ in $(seq 30); do curl -s -o /dev/null http://127.0.0.1:18333 && break; sleep 1; done; sleep 2
docker run --rm --network silt-rest-net -e AWS_ACCESS_KEY_ID=any -e AWS_SECRET_ACCESS_KEY=any -e AWS_DEFAULT_REGION=us-east-1 amazon/aws-cli --endpoint-url http://weed:8333 s3 mb s3://lake >/dev/null
docker run -d --name silt-rest --network silt-rest-net --network-alias rest -p 18181:8181 \
  -e CATALOG_WAREHOUSE=s3://lake/wh -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO \
  -e CATALOG_S3_ENDPOINT=http://weed:8333 -e CATALOG_S3_PATH__STYLE__ACCESS=true \
  -e AWS_ACCESS_KEY_ID=any -e AWS_SECRET_ACCESS_KEY=any -e AWS_REGION=us-east-1 apache/iceberg-rest-fixture >/dev/null
for _ in $(seq 60); do curl -s -o /dev/null http://127.0.0.1:18181/v1/config && break; sleep 1; done
docker run --rm --network silt-rest-net -v "$PWD/write.py:/write.py:ro" python:3.13-slim sh -c "pip install -q 'pyiceberg[pyarrow,s3fs]==0.12.0' 2>/dev/null && python /write.py" 2>&1 | tail -2
cat > "$work/s.toml" <<TOML
[[object_store]]
url = "s3://lake"
endpoint = "http://127.0.0.1:18333"
access_key_id = "any"
secret_access_key = "any"
region = "us-east-1"
allow_http = true

[[iceberg_catalog]]
name = "lake"
uri = "http://127.0.0.1:18181"
TOML
"$repo/target/debug/siltdb" -c "$work/s.toml" query "
  SELECT count(*), sum(id) FROM lake.db.events;
  SELECT label, count(*) FROM lake.db.events GROUP BY label ORDER BY label;
  SELECT count(*) FROM lake.\"db.nested\".small;
  SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema <> 'information_schema' ORDER BY 1, 2;" 2>&1 | grep -v '^+'
docker rm -f silt-rest silt-rest-weed >/dev/null 2>&1; docker network rm silt-rest-net >/dev/null 2>&1
rm -rf "$work"
