#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Iceberg (Avro) support.

# A field added to a struct that is nested inside a list or a map must be read, for the rows written
# before the field was added, as its `initial-default`, and the surrounding lists and maps must keep
# their shape (https://iceberg.apache.org/spec/#schema-evolution, "add a new optional field"; and
# https://iceberg.apache.org/spec/#default-values: `initial-default` "is used to populate the field's
# value for all records that were written before the field was added to the schema").
#
# ClickHouse itself cannot write such a schema change (ALTER accepts only primitive types, see
# checkValidSchemaEvolution), so the new schema is published the way Spark's
# `ALTER TABLE t ADD COLUMN arr.element.element.c bigint` writes it: a second entry in `schemas`,
# with the already assigned field ids unchanged. Reading the old data file against it goes through
# IIcebergSchemaTransform::transform, which walks down to the nested struct through one edge per
# list or map level and rebuilds the row on the way back up
# (src/Storages/ObjectStorage/DataLakes/Iceberg/ComplexTypeSchemaProcessorFunctions.cpp).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
mkdir -p "$DIR"
trap 'rm -rf "$DIR"' EXIT

# `arr` is a list of lists of structs and `m` is a map of maps of structs, so the nested struct of
# each column sits behind two levels of the same kind. The row has several elements per level, so a
# transform that rebuilt only one of them would change the result.
# Field ids: id 1, arr 2, m 3, arr.element 4, arr.element.element 5, (a 6, b 7),
# m.key 8, m.value 9, m.value.key 10, m.value.value 11, (a 12, b 13).
$CLICKHOUSE_LOCAL --path "$DIR/setup" --allow_insert_into_iceberg 1 -q "
CREATE TABLE t (id Int64, arr Array(Array(Tuple(a Int64, b Int64))), m Map(String, Map(String, Tuple(a Int64, b Int64))))
ENGINE = IcebergLocal('$DIR/t/', 'Parquet');
INSERT INTO t VALUES (1, [[(10, 20), (11, 21)], [(12, 22)]], {'k1': {'v1': (30, 40), 'v2': (31, 41)}, 'k2': {'v3': (32, 42)}});
" </dev/null

# v2 is the metadata version of the INSERT. v3 adds the optional field `c` with an `initial-default`
# to the innermost struct of both columns and makes that schema current; the snapshot and the data
# file keep schema-id 0, so the read has to evolve the file from schema 0 to schema 1.
python3 - "$DIR/t/metadata" <<'PY'
import json, sys
from pathlib import Path

metadata_dir = Path(sys.argv[1])
metadata = json.loads((metadata_dir / 'v2.metadata.json').read_text())
schema = json.loads(json.dumps(next(s for s in metadata['schemas'] if s['schema-id'] == metadata['current-schema-id'])))

field_id = metadata['last-column-id']
for field in schema['fields']:
    node = field['type']
    while isinstance(node, dict) and node['type'] in ('list', 'map'):
        node = node['element'] if node['type'] == 'list' else node['value']
    if isinstance(node, dict) and node['type'] == 'struct':
        field_id += 1
        node['fields'].append({'id': field_id, 'name': 'c', 'required': False, 'type': 'long', 'initial-default': 99})

schema['schema-id'] = 1
metadata['schemas'].append(schema)
metadata['current-schema-id'] = 1
metadata['last-column-id'] = field_id
(metadata_dir / 'v3.metadata.json').write_text(json.dumps(metadata))
PY

# The same data file read against both schemas: v2 without the new field, v3 with `c` = 99 in every
# nested struct and the lists and the maps unchanged.
for version in 2 3; do
    echo "v$version"
    $CLICKHOUSE_LOCAL --path "$DIR/read_$version" -q "
    SELECT id, arr, m FROM icebergLocal('$DIR/t/', SETTINGS iceberg_metadata_file_path = 'metadata/v$version.metadata.json');
    " </dev/null
done
