#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs IcebergLocal (Avro) and pyarrow

# The key and the value of a map and the element of a list are fields of the Iceberg schema with their own ids, and the fields
# of a data file are selected by id (https://iceberg.apache.org/spec/#column-projection). A Parquet field that is in the place
# of one of them with another id is a different field, so it is not read by its position: an optional value or element is NULL,
# and a file without a required one, like the key, is refused. This does not depend on what is read of the map or the list:
# a subcolumn of the structs of a list (`list.x`) is read without the list, and it is inside the element all the same.
# https://github.com/ClickHouse/ClickHouse/issues/136370

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="$(realpath "$CLICKHOUSE_TMP")/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# Creates the table `$1` with the columns `$2` and the rows `$3`. From here on it is the table `$T`, and rewrite_data_file
# changes its data file.
function create_table()
{
    local table_dir="${WORK_DIR}/$1"
    ${CLICKHOUSE_LOCAL} -q "
        SET allow_insert_into_iceberg = 1;
        CREATE TABLE t ($2) ENGINE = IcebergLocal('${table_dir}/', 'Parquet');
        INSERT INTO t VALUES $3;
    "
    T="icebergLocal('${table_dir}/')"
    DATA_FILE=$(ls "${table_dir}"/data/*.parquet)
    ORIGINAL_DATA_FILE="${table_dir}.parquet"
    cp "${DATA_FILE}" "${ORIGINAL_DATA_FILE}"
}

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

# Runs the queries `$1`, each of which is in one line. For a query that fails, prints its error in a short form.
function query()
{
    ${CLICKHOUSE_LOCAL} --ignore-error -q "$1" 2>&1 | sed -E '
        /^Received exception:$/d
        /^\(query: /d
        s/^Code: [0-9]+\. DB::Exception: (Required Iceberg field [^:]*: [^:]* has field id [0-9]+|(Requested|Column) [a-zA-Z. ]* was not found in parquet schema).* (\([A-Z_]+\))$/\1 \3/'
}

# Reads the subcolumns `$@` from the file, with and without `input_format_parquet_allow_missing_columns`. Then takes each of them
# from its column read as a whole, which has to give the same: the same values, or an error with the same code.
function subcolumns()
{
    local allow_missing_columns setting subcolumn column from_file='' from_columns=''
    for allow_missing_columns in 1 0
    do
        setting="input_format_parquet_allow_missing_columns = ${allow_missing_columns}"
        from_file+="SET ${setting}; SELECT '${setting}'; "
        from_columns+="SET ${setting}; SELECT '${setting}'; "
        for subcolumn in "$@"
        do
            column=${subcolumn%%.*}
            from_file+="SELECT '${subcolumn}', ${subcolumn} FROM $T ORDER BY id; "
            from_columns+="SELECT '${subcolumn}', ${subcolumn} FROM (SELECT id, materialize(${column}) AS ${column} FROM $T) ORDER BY id; "
        done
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

# With optional values and elements: a map at the top level (`m`), in a struct (`s`) and in a list (`l`), a list (`e`) and
# a list of lists (`ee`). With required ones: a map (`rm`) and a list (`re`).
create_table maps_and_lists "
    id Int64,
    m Map(String, Nullable(String)),
    s Tuple(child Map(String, Nullable(String))),
    l Array(Map(String, Nullable(String))),
    e Array(Nullable(String)),
    ee Array(Array(Nullable(String))),
    rm Map(String, String),
    re Array(String)" "
    (1, {'a': 'x', 'b': 'y'}, tuple(map('a', 'x', 'b', 'y')), [{'a': 'x'}, {'b': 'y', 'c': 'z'}], ['x', 'y'], [['x', 'y'], [], ['z']], {'a': 'x', 'b': 'y'}, ['x', 'y']),
    (2, {}, tuple(map()), [], [], [], {}, []),
    (3, {'d': NULL}, tuple(map('d', NULL)), [{}, {'d': NULL}], [NULL, 'z'], [[NULL, 'z']], {'d': 'z'}, ['z'])"

echo 'The field ids of the table'
rewrite_data_file
query "SELECT * FROM $T ORDER BY id"

echo 'A key with another field id'
rewrite_data_file m.key=999
query "
    SELECT * FROM $T;
    SELECT m FROM $T;
    SELECT m.values FROM $T;
    SELECT * EXCEPT m FROM $T ORDER BY id;"
rewrite_data_file s.child.key=999
query "SELECT s FROM $T"
rewrite_data_file l.element.key=999
query "SELECT l FROM $T"

echo 'An optional value or element with another field id'
rewrite_data_file m.value=999 s.child.value=999 l.element.value=999 e.element=999 ee.element.element=999
query "
    SELECT id, m, s, l, e, ee FROM $T ORDER BY id;
    SELECT m.keys FROM $T ORDER BY id;
    SELECT m.values FROM $T ORDER BY id;
    SELECT rm, re FROM $T ORDER BY id;"
query "SET input_format_parquet_allow_missing_columns = 0; SELECT m FROM $T; SELECT e FROM $T;"

echo 'A required value or element with another field id'
rewrite_data_file rm.value=999 re.element=999
query "
    SELECT rm FROM $T;
    SELECT re FROM $T;
    SELECT * EXCEPT (rm, re) FROM $T ORDER BY id;"

echo 'A key, a value and an element without a field id'
rewrite_data_file m.key= rm.value= re.element=
query "SELECT m, rm, re FROM $T ORDER BY id"

echo 'No field ids'
rewrite_data_file '*='
query "SELECT * FROM $T ORDER BY id"

# Structs in lists and maps, whose subcolumns are read. With required elements, keys and values: a list (`a`), a list of
# lists (`aa`), a list and a map in a struct (`s.l`, `s.m`), a list in the structs of a list (`al`), and maps with structs
# in the values (`m`) and in the keys (`mk`). With optional ones, which a `Nullable` makes: `oa`, `oaa`, `s.ol`, `s.om`,
# `oal` and `om`.
create_table structs "
    id Int64,
    a Array(Tuple(x Int64, y Nullable(String))),
    oa Array(Nullable(Tuple(x Int64, y Nullable(String)))),
    aa Array(Array(Tuple(x Int64))),
    oaa Array(Array(Nullable(Tuple(x Int64)))),
    s Tuple(l Array(Tuple(x Int64)), ol Array(Nullable(Tuple(x Int64))), m Map(String, Tuple(x Int64)), om Map(String, Nullable(Tuple(x Int64)))),
    al Array(Tuple(l Array(Tuple(x Int64)), t Tuple(x Int64))),
    oal Array(Nullable(Tuple(l Array(Tuple(x Int64)), t Tuple(x Int64)))),
    m Map(String, Tuple(x Int64, y Nullable(String))),
    om Map(String, Nullable(Tuple(x Int64, y Nullable(String)))),
    mk Map(Tuple(x Int64), String)" "
    (1, [(1, 'a'), (2, NULL)], [(3, 'b'), (4, NULL)], [[tuple(5)], [], [tuple(6), tuple(7)]], [[tuple(8)], [], [tuple(9), tuple(10)]], ([tuple(11)], [tuple(12)], map('k', tuple(13)), map('k', tuple(14))), [([tuple(15), tuple(16)], tuple(17)), ([], tuple(18))], [([tuple(19), tuple(20)], tuple(21)), ([], tuple(22))], {'k': (23, 'c'), 'l': (24, NULL)}, {'k': (25, 'd'), 'l': (26, NULL)}, map(tuple(27), 'e')),
    (2, [], [], [], [], ([], [], map(), map()), [], [], {}, {}, map())"

echo 'Structs in lists and maps: the field ids of the table'
rewrite_data_file
query "
    SELECT * FROM $T ORDER BY id;
    SELECT a.x, a.y, oa.x, oa.y, aa.x, oaa.x, s.l.x, s.ol.x, s.m.values.x, s.om.values.x, al.l.x, al.t.x, oal.l.x, oal.t.x, m.values.x, m.values.y, om.values.x, om.values.y, mk.keys.x FROM $T ORDER BY id LIMIT 1 FORMAT Vertical;"

echo 'Subcolumns inside an element, a key or a value with another field id'
# The required ones, and then the optional ones.
rewrite_data_file a.element=999 aa.element=999 al.element=999 m.value=999 mk.key=999 \
    oa.element=999 oaa.element.element=999 s.ol.element=999 s.om.value=999 oal.element=999 om.value=999
subcolumns a.x a.y aa.x al.l.x al.t.x m.values.x mk.keys.x oa.x oa.y oaa.x s.ol.x s.om.values.x oal.l.x oal.t.x om.values.x om.values.y
query "
    SELECT id FROM $T WHERE has(a.x, 1);
    SELECT id FROM $T WHERE has(oa.x, 0);
    SELECT id, oa.x, oa.y, s.l.x, s.m.values.x FROM $T ORDER BY id;"

echo 'Inside the element of a list in a list, in the structs of a list and in a struct, and inside the value of a map without the key'
rewrite_data_file aa.element.element=999 al.element.l.element=999 s.l.element=999 s.m.value=999 m.key=999
subcolumns aa.x al.l.x s.l.x s.m.values.x m.values.x a.x oa.y oaa.x oal.l.x om.values.y mk.keys.x
# This one is not inside the element of the list `al.l`.
query "SELECT al.t.x FROM $T ORDER BY id"

# Lists without the middle group (two-level lists) of numbers (`c`, `oc`) and of structs (`a`, `oa`): the repeated field is
# the element. The elements of `oc` and `oa` are optional in the table. The data files are from
# data_iceberg/two_level_lists/generate.py.
create_table two_level_lists "
    id Int64,
    c Array(Int64),
    oc Array(Nullable(Int64)),
    a Array(Tuple(x Int64, y Nullable(String))),
    oa Array(Nullable(Tuple(x Int64, y Nullable(String))))" "
    (1, [1, 2], [3, 4], [(5, 'a'), (6, NULL)], [(7, 'b'), (8, NULL)]),
    (2, [], [], [], [])"

echo 'Two-level lists: the field ids of the table'
cp "${CUR_DIR}/data_iceberg/two_level_lists/table_field_ids.parquet" "${DATA_FILE}"
# Without `a` and `oa`: the fields of the structs of a two-level list are not found by their field ids, which is not about
# the field id of the element.
query "SELECT id, c, oc FROM $T ORDER BY id"

echo 'Two-level lists: elements with other field ids'
cp "${CUR_DIR}/data_iceberg/two_level_lists/other_element_field_ids.parquet" "${DATA_FILE}"
subcolumns c oc a.x oa.x oa.y
