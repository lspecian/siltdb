#!/bin/bash
# Writes warehouse/db/equality, a format v2 table with equality deletes.
# Run from the repository root. pyiceberg cannot write equality deletes
# itself: generate.py commits the delete files through its lower-level API,
# and fix.py then moves them into a delete manifest and writes their
# equality ids as ints, as the spec and Java Iceberg (Flink) have them.
#
# The table: ids 0 to 29 (kind by id % 3, v = id or NULL for multiples of
# ten), then deletes of id 3 and 7 and of (kind, v) = ('buy', 5) and
# ('click', NULL), then ids 3 and 100 to 104 again. Trino 484 answers
#   count 32, sum(id) 933, 7 rows with id < 10
# and keeps the later id 3.
set -eu
work=$(mktemp -d)
here=tests/data/iceberg/equality
docker run --rm -v "$work:/out" -v "$PWD/$here/generate.py:/gen.py:ro" -v "$PWD/$here/fix.py:/fix.py:ro" \
  python:3.13-slim sh -c "pip install -q 'pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]==0.12.0' fastavro \
  && python /gen.py && python /fix.py"
rm -rf tests/data/iceberg/warehouse/db/equality
cp -R "$work/warehouse/db/equality" tests/data/iceberg/warehouse/db/equality
rm -rf "$work"
