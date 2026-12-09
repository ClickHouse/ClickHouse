#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs IcebergLocal (Avro) and pyarrow

# The key and the value of a map and the element of a list are fields of the Iceberg schema with their own ids, and the fields
# of a data file are selected by id (https://iceberg.apache.org/spec/#column-projection). A Parquet field that is in the place
# of one of them with another id is a different field, so it is not read by its position: an optional value or element is NULL,
# and a file without a required one, like the key, is refused.
# https://github.com/ClickHouse/ClickHouse/issues/136370

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="$(realpath "$CLICKHOUSE_TMP")/${CLICKHOUSE_TEST_UNIQUE_NAME}"
ORIGINAL_DATA_FILE="${TABLE_DIR}.parquet"
rm -rf "${TABLE_DIR}" "${ORIGINAL_DATA_FILE}"
trap 'rm -rf "${TABLE_DIR}" "${ORIGINAL_DATA_FILE}"' EXIT

# With optional values and elements: a map at the top level (`m`), in a struct (`s`) and in a list (`l`), a list (`e`) and
# a list of lists (`ee`). With required ones: a map (`rm`) and a list (`re`).
${CLICKHOUSE_LOCAL} -q "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE t
    (
        id Int64,
        m Map(String, Nullable(String)),
        s Tuple(child Map(String, Nullable(String))),
        l Array(Map(String, Nullable(String))),
        e Array(Nullable(String)),
        ee Array(Array(Nullable(String))),
        rm Map(String, String),
        re Array(String)
    )
    ENGINE = IcebergLocal('${TABLE_DIR}/', 'Parquet');
    INSERT INTO t VALUES
        (1, {'a': 'x', 'b': 'y'}, tuple(map('a', 'x', 'b', 'y')), [{'a': 'x'}, {'b': 'y', 'c': 'z'}], ['x', 'y'], [['x', 'y'], [], ['z']], {'a': 'x', 'b': 'y'}, ['x', 'y']),
        (2, {}, tuple(map()), [], [], [], {}, []),
        (3, {'d': NULL}, tuple(map('d', NULL)), [{}, {'d': NULL}], [NULL, 'z'], [[NULL, 'z']], {'d': 'z'}, ['z']);
"
DATA_FILE=$(ls "${TABLE_DIR}"/data/*.parquet)
cp "${DATA_FILE}" "${ORIGINAL_DATA_FILE}"

# Rewrites the data file from the one that ClickHouse wrote, changing the field ids of the fields given as `path=id`, where the
# path is the one of the field in the Iceberg schema (`m.key`, `l.element.value`); an empty id removes the field id, and
# the path `*` is every field. This is how the tables `missing_map_keys` of the DuckDB Iceberg extension tests were made.
function rewrite_data_file()
{
python3 - "${ORIGINAL_DATA_FILE}" "${DATA_FILE}" "$@" <<'PY'
import sys
import pyarrow as pa
import pyarrow.parquet as pq

source, destination = sys.argv[1:3]
field_ids = dict(argument.split("=") for argument in sys.argv[3:])


def rewrite(field, path):
    typ = field.type
    if pa.types.is_map(typ):
        typ = pa.map_(rewrite(typ.key_field, path + ".key"), rewrite(typ.item_field, path + ".value"))
    elif pa.types.is_struct(typ):
        typ = pa.struct([rewrite(child, path + "." + child.name) for child in typ])
    elif pa.types.is_list(typ):
        typ = pa.list_(rewrite(typ.value_field, path + ".element"))
    field = field.with_type(typ)
    field_id = field_ids.get(path, field_ids.get("*"))
    if field_id is None:
        return field
    return field.with_metadata({b"PARQUET:field_id": field_id.encode()}) if field_id else field.remove_metadata()


table = pq.read_table(source)
schema = pa.schema([rewrite(field, field.name) for field in table.schema])
pq.write_table(pa.Table.from_arrays(table.columns, schema=schema), destination)
PY
}

# Prints the error of a query that has to fail.
function error()
{
    ${CLICKHOUSE_LOCAL} -q "$1" 2>&1 \
        | grep -o -m1 -E 'Required Iceberg field [^:]*: [^:]* has field id [0-9]+|Requested [a-zA-Z ]* was not found in parquet schema|\([A-Z_]+\)$' \
        | paste -sd ' '
}

T="icebergLocal('${TABLE_DIR}/')"

echo 'The field ids of the table'
rewrite_data_file
${CLICKHOUSE_LOCAL} -q "SELECT * FROM $T ORDER BY id"

echo 'A key with another field id'
rewrite_data_file m.key=999
error "SELECT * FROM $T"
error "SELECT m FROM $T"
error "SELECT m.values FROM $T"
${CLICKHOUSE_LOCAL} -q "SELECT * EXCEPT m FROM $T ORDER BY id"
rewrite_data_file s.child.key=999
error "SELECT s FROM $T"
rewrite_data_file l.element.key=999
error "SELECT l FROM $T"

echo 'An optional value or element with another field id'
rewrite_data_file m.value=999 s.child.value=999 l.element.value=999 e.element=999 ee.element.element=999
${CLICKHOUSE_LOCAL} -q "
    SELECT id, m, s, l, e, ee FROM $T ORDER BY id;
    SELECT m.keys FROM $T ORDER BY id;
    SELECT m.values FROM $T ORDER BY id;
    SELECT rm, re FROM $T ORDER BY id;
"
error "SELECT m FROM $T SETTINGS input_format_parquet_allow_missing_columns = 0"
error "SELECT e FROM $T SETTINGS input_format_parquet_allow_missing_columns = 0"

echo 'A required value or element with another field id'
rewrite_data_file rm.value=999 re.element=999
error "SELECT rm FROM $T"
error "SELECT re FROM $T"
${CLICKHOUSE_LOCAL} -q "SELECT * EXCEPT (rm, re) FROM $T ORDER BY id"

echo 'A key, a value and an element without a field id'
rewrite_data_file m.key= rm.value= re.element=
${CLICKHOUSE_LOCAL} -q "SELECT m, rm, re FROM $T ORDER BY id"

echo 'No field ids'
rewrite_data_file '*='
${CLICKHOUSE_LOCAL} -q "SELECT * FROM $T ORDER BY id"
