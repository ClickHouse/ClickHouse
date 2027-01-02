#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Iceberg (Avro) support.

# The key and the value of a map and the element of a list are fields of the Iceberg schema with their own ids. In a data file
# without field ids they get the ids of the table property `schema.name-mapping.default`, like every other field, and the
# fields of a data file are selected by id (https://iceberg.apache.org/spec/#column-projection). So a key, a value or an
# element that the mapping gives another field id than the schema has, or gives no field id, is not in the file: an optional
# value or element is NULL, and a file without a required one, like the key, is refused. This does not depend on what is read
# of the map or the list: a subcolumn of the structs of a list (`list.x`) is read without the list, and it is inside the element
# all the same. The same for the field ids of the data file itself is in 06071_iceberg_map_key_field_id.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="$(realpath "$CLICKHOUSE_TMP")/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT
TABLE_DIR="${WORK_DIR}/t"

# With optional values and elements: a map (`m`), a list (`e`), a list of lists (`ee`), a list of structs (`oa`) and a map
# with structs in the values (`om`). With required ones: a map (`rm`), a list (`re`) and a list of structs (`a`).
# An optional struct is read as a `Tuple` that is not `Nullable`, so the one that is NULL is the tuple of the defaults of its
# fields: `(0, NULL)` in `oa`.
COLUMNS="
    id Int64,
    m Map(String, Nullable(String)),
    e Array(Nullable(String)),
    ee Array(Array(Nullable(String))),
    oa Array(Nullable(Tuple(x Int64, y Nullable(String)))),
    om Map(String, Nullable(Tuple(x Int64))),
    rm Map(String, String),
    re Array(String),
    a Array(Tuple(x Int64, y Nullable(String)))"
ROWS="
    (1, {'a': 'x', 'b': 'y'}, ['x', 'y'], [['x', 'y'], [], ['z']], [(1, 'p'), (2, NULL)], map('k', tuple(3)), {'a': 'x', 'b': 'y'}, ['x', 'y'], [(4, 'q'), (5, NULL)]),
    (2, {}, [], [], [], map(), {}, [], [])"

# The table, and in the place of its data file the same rows without field ids, as in an imported file.
${CLICKHOUSE_LOCAL} -q "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE t (${COLUMNS}) ENGINE = IcebergLocal('${TABLE_DIR}/', 'Parquet');
    INSERT INTO t VALUES ${ROWS};
"
DATA_FILE=$(ls "${TABLE_DIR}"/data/*.parquet)
# The metadata file of the insert is the last one.
for BASE_METADATA in "${TABLE_DIR}"/metadata/v*.metadata.json; do :; done
${CLICKHOUSE_LOCAL} -q "
    CREATE TABLE imported (${COLUMNS}) ENGINE = Memory;
    INSERT INTO imported VALUES ${ROWS};
    INSERT INTO FUNCTION file('${DATA_FILE}', Parquet) SELECT * FROM imported ORDER BY id SETTINGS engine_file_truncate_on_insert = 1;
"

# Writes a metadata file with the name mapping of the schema, in which the fields given as `path=id` have that field id, and
# the fields given as `path=` have no entry. The path is the one of the field in the Iceberg schema (`m.key`,
# `ee.element.element`). A struct that gets another field id gets other ones for its fields too: a mapping with a field id
# of the schema under another parent than in the schema is not used at all. From here on the table with this mapping is `$T`.
MAPPINGS=0
function set_name_mapping()
{
    MAPPINGS=$((MAPPINGS + 1))
    local metadata_file="0000${MAPPINGS}-name-mapping.metadata.json"
    python3 - "${BASE_METADATA}" "${TABLE_DIR}/metadata/${metadata_file}" "$@" <<'PY'
import json
import sys

base, destination = sys.argv[1:3]
field_ids = dict(argument.split("=") for argument in sys.argv[3:])


def fields_of(field_type):
    if not isinstance(field_type, dict):
        return []
    if field_type["type"] == "struct":
        return [(field["name"], field["id"], field["type"]) for field in field_type["fields"]]
    if field_type["type"] == "list":
        return [("element", field_type["element-id"], field_type["element"])]
    return [("key", field_type["key-id"], field_type["key"]), ("value", field_type["value-id"], field_type["value"])]


def entries(field_type, path):
    result = []
    for name, field_id, nested_type in fields_of(field_type):
        field_id = field_ids.get(path + name, field_id)
        if field_id == "":
            continue
        entry = {"names": [name], "field-id": int(field_id)}
        nested = entries(nested_type, path + name + ".")
        if nested:
            entry["fields"] = nested
        result.append(entry)
    return result


with open(base) as f:
    metadata = json.load(f)
schema = next(schema for schema in metadata["schemas"] if schema["schema-id"] == metadata["current-schema-id"])
metadata.setdefault("properties", {})["schema.name-mapping.default"] = json.dumps(entries(schema, ""))
with open(destination, "w") as f:
    json.dump(metadata, f)
PY
    T="icebergLocal('${TABLE_DIR}/', SETTINGS iceberg_metadata_file_path = 'metadata/${metadata_file}')"
}

# Runs the queries `$1`, each of which is in one line. For a query that fails, prints its error in a short form.
function query()
{
    ${CLICKHOUSE_LOCAL} --ignore-error -q "$1" 2>&1 | sed -E '
        /^Received exception:$/d
        /^\(query: /d
        s/^Code: [0-9]+\. DB::Exception: (Required Iceberg field [^:]*: [^:]* has (field id [0-9]+|no field id in the name mapping)|(Requested|Column) [a-zA-Z. ]* was not found in parquet schema).* (\([A-Z_]+\))$/\1 \4/'
}

# Reads the subcolumns `$@` from the file. Then takes each of them from its column read as a whole, which has to give the
# same: the same values, or an error with the same code.
function subcolumns()
{
    local subcolumn column from_file='' from_columns=''
    for subcolumn in "$@"
    do
        column=${subcolumn%%.*}
        from_file+="SELECT '${subcolumn}', ${subcolumn} FROM $T ORDER BY id; "
        from_columns+="SELECT '${subcolumn}', ${subcolumn} FROM (SELECT id, materialize(${column}) AS ${column} FROM $T) ORDER BY id; "
    done
    from_file=$(query "${from_file}")
    from_columns=$(query "${from_columns}")
    echo "${from_file}"
    if [ "$(sed -E 's/^.* (\([A-Z_]+\))$/\1/' <<< "${from_file}")" != "$(sed -E 's/^.* (\([A-Z_]+\))$/\1/' <<< "${from_columns}")" ]
    then
        echo 'The columns read as a whole give another result:'
        echo "${from_columns}"
    fi
}

echo 'The field ids of the schema'
set_name_mapping
query "SELECT * FROM $T ORDER BY id"
subcolumns m.keys m.values oa.x oa.y om.values.x a.x a.y

echo 'An optional value or element with another field id'
set_name_mapping m.value=999 e.element=998 ee.element.element=997 \
    oa.element=996 oa.element.x=995 oa.element.y=994 om.value=993 om.value.x=992
query "
    SELECT id, m, e, ee, oa, om FROM $T ORDER BY id;
    SELECT id, rm, re, a FROM $T ORDER BY id;
    SELECT id FROM $T WHERE has(e, 'x');
    SELECT id FROM $T WHERE has(e, NULL);
    SELECT id FROM $T WHERE m['a'] IS NULL ORDER BY id;
    SET input_format_parquet_allow_missing_columns = 0; SELECT m FROM $T; SELECT e FROM $T;"
subcolumns m.keys m.values oa.x oa.y om.values.x

echo 'An optional value or element without a field id in the mapping'
set_name_mapping m.value= e.element= ee.element.element= oa.element= om.value=
query "
    SELECT id, m, e, ee, oa, om FROM $T ORDER BY id;
    SELECT id, rm, re, a FROM $T ORDER BY id;
    SELECT id FROM $T WHERE has(e, 'x');
    SELECT id FROM $T WHERE has(e, NULL);
    SELECT id FROM $T WHERE m['a'] IS NULL ORDER BY id;"
subcolumns m.keys m.values oa.x oa.y om.values.x

echo 'A key with another field id'
set_name_mapping m.key=999
query "
    SELECT * FROM $T;
    SELECT m FROM $T;
    SELECT * EXCEPT m FROM $T ORDER BY id;"
subcolumns m.keys m.values

echo 'A key without a field id in the mapping'
set_name_mapping m.key=
query "
    SELECT m FROM $T;
    SELECT * EXCEPT m FROM $T ORDER BY id;"
subcolumns m.keys m.values

echo 'A required value or element with another field id'
set_name_mapping rm.value=999 re.element=998 a.element=997 a.element.x=996 a.element.y=995 ee.element=994 ee.element.element=993
query "
    SELECT rm FROM $T;
    SELECT re FROM $T;
    SELECT a FROM $T;
    SELECT ee FROM $T;
    SELECT * EXCEPT (rm, re, a, ee) FROM $T ORDER BY id;"
subcolumns rm.values a.x a.y

echo 'A required value or element without a field id in the mapping'
set_name_mapping rm.value= re.element= a.element= ee.element=
query "
    SELECT rm FROM $T;
    SELECT re FROM $T;
    SELECT a FROM $T;
    SELECT ee FROM $T;
    SELECT * EXCEPT (rm, re, a, ee) FROM $T ORDER BY id;"
subcolumns rm.values a.x a.y
