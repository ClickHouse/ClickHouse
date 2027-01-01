#!/usr/bin/env bash
# Tags: long, no-fasttest
# Tag no-fasttest: needs MinIO

# `INSERT INTO t SELECT ... FROM <table function>` fills the fields missing in the input with the `DEFAULT`s of `t`.
# A `DEFAULT` that reads a column the `INSERT` does not write (`ALIAS`, `MATERIALIZED`, `EPHEMERAL`, or a column left out
# of the column list) must give the value of a direct insert into `t`. Each case prints the rows of the direct insert
# and of the `INSERT SELECT` from `file`, `s3Cluster` and `input`, which must all be equal.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -u

S3_DIR="http://localhost:11111/test/${CLICKHOUSE_DATABASE}/05501"
FILE_DIR="${CLICKHOUSE_DATABASE}_05501"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"

# The first row of each input lacks the defaulted fields, the second one has them.
declare -A INPUT=(
    [rows]='{"id":1}
{"id":2,"q":100}'
    [array_rows]='{"id":1}
{"id":2,"q":[100]}'
    [column_list_rows]='{"id":1}
{"id":2,"q_od":100,"q_nd":200}'
    [x_rows]='{"id":1,"x":100}'
)

SETUP="
    CREATE TABLE kv_source (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k;
    INSERT INTO kv_source VALUES (1, 42);
    CREATE DICTIONARY kv_dictionary (k UInt32, v UInt32) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'kv_source' DB '${CLICKHOUSE_DATABASE}'))
    LAYOUT(FLAT()) LIFETIME(0);"
for input in "${!INPUT[@]}"; do
    SETUP+="
        INSERT INTO FUNCTION s3('${S3_DIR}/${input}.jsonl', 'RawBLOB', 'raw String') SETTINGS s3_truncate_on_insert = 1
        VALUES ('${INPUT[$input]}');
        INSERT INTO FUNCTION file('${FILE_DIR}/${input}.jsonl', 'RawBLOB', 'raw String') SETTINGS engine_file_truncate_on_insert = 1
        VALUES ('${INPUT[$input]}');"
done

NAMES=()
declare -A INPUT_OF INSERT_COLUMNS SELECT_LIST DIRECT_ROWS
FILE_INSERTS=""
S3CLUSTER_INSERTS=""
PRINT=""
DROP="DROP DICTIONARY kv_dictionary; DROP TABLE kv_source;"

# check <name> <input> <columns> <INSERT column list> <SELECT list> [<rows of the direct insert>]
function check()
{
    local name=$1
    NAMES+=("${name}")
    INPUT_OF[${name}]=$2
    INSERT_COLUMNS[${name}]=$4
    SELECT_LIST[${name}]=$5
    DIRECT_ROWS[${name}]=${6:-${INPUT[$2]}}

    SETUP+="
        CREATE TABLE ${name}_direct ($3) ENGINE = Memory;
        CREATE TABLE ${name}_file AS ${name}_direct;
        CREATE TABLE ${name}_s3cluster AS ${name}_direct;
        CREATE TABLE ${name}_input AS ${name}_direct;"
    FILE_INSERTS+="
        INSERT INTO ${name}_file $4 SELECT $5 FROM file('${FILE_DIR}/$2.jsonl', 'JSONEachRow');"
    S3CLUSTER_INSERTS+="
        INSERT INTO ${name}_s3cluster $4 SELECT $5 FROM s3Cluster('${CLUSTER}', '${S3_DIR}/$2.jsonl', 'JSONEachRow')
        SETTINGS parallel_distributed_insert_select = 0;"
    for path in direct file s3cluster input; do
        PRINT+="SELECT '${name}', '${path}', * FROM ${name}_${path} ORDER BY ALL;"
        DROP+="DROP TABLE ${name}_${path};"
    done
}

check alias rows "id UInt32, al UInt32 ALIAS id + 1, q UInt32 DEFAULT al + 1" "" "*"
check alias_of_alias rows "id UInt32, a UInt32 ALIAS id + 1, b UInt32 ALIAS a * 10, q UInt32 DEFAULT b + 1" "" "*"
check narrow_alias rows "id UInt32, al UInt8 ALIAS id + 300, q UInt32 DEFAULT al" "" "*"
check materialized rows "id UInt32, m UInt32 MATERIALIZED id + 100, q UInt32 DEFAULT m + 1" "" "*"
check ephemeral rows "id UInt32, e UInt32 EPHEMERAL id + 100, q UInt32 DEFAULT e + 1" "" "*"
check lambda_body array_rows "id UInt32, al UInt32 ALIAS id + 1, q Array(UInt32) DEFAULT arrayMap(x -> x + al, [id])" "" "*"
check lambda_parameter array_rows "id UInt32, al UInt32 ALIAS id + 1, q Array(UInt32) DEFAULT arrayMap(al -> al + 1, [id])" "" "*"

# The body reads the lambda parameter by its full name, not the unwritten column `a.b`.
check dotted_lambda_parameter array_rows "id UInt32, \`a.b\` UInt32, q Array(UInt32) DEFAULT arrayMap(\`a.b\` -> a.b, [id])" \
    "(id, q)" "id, q"
check dotted_lambda_parameter_in_function array_rows "id UInt32, \`a.b\` UInt32, q Array(UInt32) DEFAULT arrayMap(\`a.b\` -> a.b + 1, [id])" \
    "(id, q)" "id, q"

# `formatRow` reads the names of its arguments: of the substituted column and of a lambda parameter.
check argument_name rows "id UInt32, al UInt32 ALIAS id + 1, q String DEFAULT formatRowNoNewline('JSONEachRow', al)" "" "*"
check lambda_parameter_name rows "id UInt32, al UInt32 ALIAS id + 1,
    q String DEFAULT concat(toString(al), arrayMap(id -> formatRowNoNewline('JSONEachRow', id), [5])[1])" "" "*"

# An identifier named like an expression alias reads the alias, not the unwritten column `a`, and an alias of a column that
# no `DEFAULT` reads changes nothing.
check expression_alias rows "id UInt32, a UInt32, q UInt32 DEFAULT (toUInt32(5) AS a) + a" "(id, q)" "id, q"
check expression_alias_in_lambda rows "id UInt32, a UInt32, q UInt32 DEFAULT (toUInt32(5) AS a) + arrayMap(x -> x + a, [id])[1]" \
    "(id, q)" "id, q"
check expression_alias_of_unread_column rows "id UInt32, a UInt32, v UInt32 ALIAS (toUInt32(5) AS a) + 1, q UInt32 DEFAULT a + 1" \
    "(id, q)" "id, q"

# Columns left out of the column list: one with a `DEFAULT`, one without.
check column_list column_list_rows "id UInt32, od UInt32 DEFAULT id * 10, nd UInt32, q_od UInt32 DEFAULT od + 1, q_nd UInt32 DEFAULT nd + 1" \
    "(id, q_od, q_nd)" "id, q_od, q_nd"

# The input field `id` is inserted into `x`, so the `DEFAULT` of `q` reads the unwritten column `id`, not the field.
check collision rows "x UInt32, id UInt32 DEFAULT 5, q UInt32 DEFAULT id + 1" "(x, q)" "id, q" '{"x":1}
{"x":2,"q":100}'

# The input field `x` is inserted into `q`, so the hint column `x` has the `DEFAULT` of `q`, which reads the unwritten column `x`
# and is aliased by `x` itself: the value of `x` replaces the argument without taking its name.
check renamed_hint_column rows "id UInt32, x UInt32 DEFAULT 5, q UInt32 DEFAULT x + 1" "(id, q)" "id, x" '{"id":1}
{"id":2}'

check dict_get rows "id UInt32, name String ALIAS '${CLICKHOUSE_DATABASE}.kv_dictionary', q UInt32 DEFAULT dictGet(name, 'v', id)" "" "*"

check diamond rows "id UInt32, a1 UInt32 ALIAS id + id, a2 UInt32 ALIAS a1 + a1, a3 UInt32 ALIAS a2 + a2, a4 UInt32 ALIAS a3 + a3,
    a5 UInt32 ALIAS a4 + a4, q UInt32 DEFAULT a5 + 1" "" "*"

$CLICKHOUSE_CLIENT -q "${SETUP}"

for name in "${NAMES[@]}"; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- \
        <<< "INSERT INTO ${name}_direct ${INSERT_COLUMNS[$name]} FORMAT JSONEachRow ${DIRECT_ROWS[$name]}"
    # `input` is fed by the client, which computes the `DEFAULT`s itself and has no dictionaries.
    if [[ $name != dict_get ]]; then
        $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_input ${INSERT_COLUMNS[$name]} SELECT ${SELECT_LIST[$name]} FROM input() FORMAT JSONEachRow" \
            <<< "${INPUT[${INPUT_OF[$name]}]}"
    fi
done

$CLICKHOUSE_CLIENT --ignore-error -q "${FILE_INSERTS}"
$CLICKHOUSE_CLIENT --ignore-error -q "${S3CLUSTER_INSERTS}"
$CLICKHOUSE_CLIENT -q "${PRINT}"

# Nothing is substituted when the values have more than `max_expanded_ast_elements` elements. This does not fail an `INSERT`
# that does not compute the `DEFAULT`: `generateRandom` never does, and the input field `x` has the values of `q`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE expansion_limit AS diamond_direct;
    SET max_expanded_ast_elements = 100;
    INSERT INTO expansion_limit SELECT * FROM generateRandom() LIMIT 1;
    INSERT INTO expansion_limit (id, q) SELECT id, x FROM file('${FILE_DIR}/x_rows.jsonl', 'JSONEachRow');
    SELECT 'expansion_limit', count(), countIf(id = 1 AND q = 100) FROM expansion_limit;"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO expansion_limit SELECT * FROM file('${FILE_DIR}/rows.jsonl', 'JSONEachRow')
    SETTINGS max_expanded_ast_elements = 100" 2>&1 | grep -o -m1 'UNKNOWN_IDENTIFIER'

# The table computes `m` itself, and the table function cannot compute the same non-deterministic value for `q`, so the
# read of `m` is not substituted.
$CLICKHOUSE_CLIENT -q "CREATE TABLE volatile_default (id UInt32, m UInt32 MATERIALIZED rand(), q UInt32 DEFAULT m) ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT -q "INSERT INTO volatile_default SELECT * FROM file('${FILE_DIR}/rows.jsonl', 'JSONEachRow')" 2>&1 | grep -o -m1 'UNKNOWN_IDENTIFIER'

# Nothing is substituted when the `DEFAULT`s or the values they read define an expression alias, which any of the `DEFAULT`s
# evaluated together may read: `q` reads the alias `a` of `r`, and `al` is not substituted.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE alias_of_other_default (id UInt32, a UInt32, q UInt32 DEFAULT a + 1, r UInt32 DEFAULT (toUInt32(7) AS a) * 2)
    ENGINE = MergeTree ORDER BY id;
    INSERT INTO alias_of_other_default (id, q, r) SELECT id, q, r FROM file('${FILE_DIR}/rows.jsonl', 'JSONEachRow');
    SELECT 'alias_of_other_default', * FROM alias_of_other_default ORDER BY ALL;
    CREATE TABLE alias_in_value (id UInt32, x UInt32, al UInt32 ALIAS (id AS x) * 2, q UInt32 DEFAULT arrayMap(y -> al, [7])[1] + x)
    ENGINE = MergeTree ORDER BY id;"
$CLICKHOUSE_CLIENT -q "INSERT INTO alias_in_value SELECT * FROM file('${FILE_DIR}/x_rows.jsonl', 'JSONEachRow')" 2>&1 \
    | grep -o -m1 'UNKNOWN_IDENTIFIER'

# Nothing is substituted when a lambda parameter would capture a column that the value reads: `id` or `a.b` in the value of `al`.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE lambda_capture (id UInt32, al UInt32 ALIAS id + 1, q Array(UInt32) DEFAULT arrayMap(id -> id + al, [7]))
    ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dotted_lambda_capture (id UInt32, \`a.b\` UInt32, al UInt32 ALIAS a.b + 1, q Array(UInt32) DEFAULT arrayMap(\`a.b\` -> a.b + al, [7]))
    ENGINE = MergeTree ORDER BY id"
for table in lambda_capture dotted_lambda_capture; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${table} SELECT * FROM file('${FILE_DIR}/array_rows.jsonl', 'JSONEachRow')" 2>&1 \
        | grep -o -m1 'UNKNOWN_IDENTIFIER'
done

# The input field `x` is inserted into `id`, so the value of `a` cannot be computed from it, and the read of `a` is not substituted.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE misbound_value (x UInt32, id UInt32, a UInt32 DEFAULT x + 1, q UInt32 DEFAULT a + 1) ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT -q "INSERT INTO misbound_value (x, id, q) SELECT id, x, q FROM file('${FILE_DIR}/x_rows.jsonl', 'JSONEachRow')" 2>&1 \
    | grep -o -m1 'UNKNOWN_IDENTIFIER'

# The sizes of the arrays of the unwritten `n.b` come from `n.a`, so the read of `n.b` is not substituted.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE nested_member (id UInt32, n Nested(a UInt32, b UInt32), q Array(UInt32) DEFAULT n.b) ENGINE = MergeTree ORDER BY id"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO nested_member (id, \`n.a\`, q) SELECT id, \`n.a\`, q FROM file('${FILE_DIR}/array_rows.jsonl', 'JSONEachRow')" 2>&1 \
    | grep -o -m1 'UNKNOWN_IDENTIFIER'

# The value of a column without a `DEFAULT` has the type of the column.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE typed_default (id UInt32, d Date, e Enum8('x' = 1), q String DEFAULT concat(toString(d), toString(e))) ENGINE = MergeTree ORDER BY id;
    INSERT INTO typed_default (id, q) SELECT id, q FROM file('${FILE_DIR}/rows.jsonl', 'JSONEachRow');
    INSERT INTO typed_default (id, q) SELECT id, q FROM s3Cluster('${CLUSTER}', '${S3_DIR}/rows.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0;
    SELECT 'typed_default', * FROM typed_default ORDER BY ALL;"

# With `enable_named_columns_in_function_tuple`, `tuple` names its elements after its arguments, so `q` is `id + 2`, as in a
# direct insert.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tuple_name (id UInt32, al UInt32 ALIAS id + 1, q UInt32 DEFAULT tupleElement(tuple(al), 'al', toUInt32(0)))
    ENGINE = MergeTree ORDER BY id;
    SET enable_named_columns_in_function_tuple = 1;
    INSERT INTO tuple_name SELECT * FROM file('${FILE_DIR}/rows.jsonl', 'JSONEachRow');
    SELECT 'tuple_name', * FROM tuple_name ORDER BY ALL;"

$CLICKHOUSE_CLIENT -q "${DROP}
    DROP TABLE expansion_limit, volatile_default, alias_of_other_default, alias_in_value, lambda_capture, dotted_lambda_capture,
        misbound_value, nested_member, typed_default, tuple_name;"
rm -rf "${USER_FILES_PATH:?}/${FILE_DIR}"
