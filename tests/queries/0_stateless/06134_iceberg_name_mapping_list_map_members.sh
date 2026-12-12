#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Iceberg (Avro) support.

# A list element and a map key or value of a data file without field ids are the fields of the table only if
# `schema.name-mapping.default` gives them their field ids; otherwise they are absent from the file and read as NULL
# (https://iceberg.apache.org/spec/#column-projection), and a required one is an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The table: `id` 1, `l` 2, `m` 3, `l.element` 4, `m.key` 5, `m.value` 6.
$CLICKHOUSE_LOCAL --path "$DIR/setup" --allow_insert_into_iceberg 1 -q "
CREATE TABLE t (id Int64, l Array(Nullable(Int64)), m Map(String, Nullable(Int64))) ENGINE = IcebergLocal('$DIR/t/', 'Parquet');
INSERT INTO t VALUES (1, [10, 20], {'k': 30});
INSERT INTO FUNCTION file('$DIR/no_ids.parquet', 'Parquet') SELECT * FROM t;
" </dev/null

# Replace the data file with the same data without field ids, and add metadata files with name mappings.
python3 - "$DIR" <<'PY'
import json, shutil, sys
from pathlib import Path

d = Path(sys.argv[1])
t = d / 't'
metadata = json.loads((t / 'metadata/v2.metadata.json').read_text())

def write(version, mapping):
    m = json.loads(json.dumps(metadata))
    m.setdefault('properties', {})['schema.name-mapping.default'] = json.dumps(mapping)
    (t / f'metadata/v{version}.metadata.json').write_text(json.dumps(m))

# All field ids as in the table.
write(3, [
    {'field-id': 1, 'names': ['id']},
    {'field-id': 2, 'names': ['l'], 'fields': [{'field-id': 4, 'names': ['element']}]},
    {'field-id': 3, 'names': ['m'], 'fields': [{'field-id': 5, 'names': ['key']}, {'field-id': 6, 'names': ['value']}]}])
# The list element and the map value bound to field ids that are not in the table.
write(4, [
    {'field-id': 1, 'names': ['id']},
    {'field-id': 2, 'names': ['l'], 'fields': [{'field-id': 104, 'names': ['element']}]},
    {'field-id': 3, 'names': ['m'], 'fields': [{'field-id': 5, 'names': ['key']}, {'field-id': 106, 'names': ['value']}]}])
# The list element and the map value not in the mapping.
write(5, [
    {'field-id': 1, 'names': ['id']},
    {'field-id': 2, 'names': ['l']},
    {'field-id': 3, 'names': ['m'], 'fields': [{'field-id': 5, 'names': ['key']}]}])
# The required map key bound to a field id that is not in the table.
write(6, [
    {'field-id': 1, 'names': ['id']},
    {'field-id': 2, 'names': ['l'], 'fields': [{'field-id': 4, 'names': ['element']}]},
    {'field-id': 3, 'names': ['m'], 'fields': [{'field-id': 105, 'names': ['key']}, {'field-id': 6, 'names': ['value']}]}])

shutil.copyfile(d / 'no_ids.parquet', next((t / 'data').glob('*.parquet')))
PY

for version in 3 4 5 6; do
    echo "v$version"
    $CLICKHOUSE_LOCAL --path "$DIR/read_$version" -q "
    SELECT * FROM icebergLocal('$DIR/t/', SETTINGS iceberg_metadata_file_path = 'metadata/v$version.metadata.json')
    SETTINGS use_iceberg_partition_pruning = 0
    " </dev/null 2>&1 | grep -oE '^[0-9].*|ICEBERG_SPECIFICATION_VIOLATION' | head -1
done

rm -rf "$DIR"
