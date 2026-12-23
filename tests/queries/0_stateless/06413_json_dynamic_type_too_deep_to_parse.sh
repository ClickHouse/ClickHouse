#!/usr/bin/env bash
# A value whose type name the data type parser would not read back (deeper than
# DataTypeFactory::data_type_max_parse_depth) is refused when it enters a JSON or Dynamic column, so every
# accepted value can still be read through `remote` and an external DISTINCT. Rows stored with such a type
# without type inference can still be read and merged.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function literal()
{
    local open close
    open=$(printf '%*s' "$1" '' | tr ' ' '[')
    close=$(printf '%*s' "$1" '' | tr ' ' ']')
    echo "${open}1${close}"
}

# Sends the query from stdin over HTTP, so that the server parses all data itself.
function http()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- 2>&1
}

function report_seen()
{
    if [ "$2" -gt 0 ] && [ "$3" -gt 0 ]; then
        echo "$1: accepted and refused seen"
    else
        echo "$1: accepted $2, refused $3"
    fi
}

# ok, refused (the parser's depth errors) or the unexpected error.
function outcome()
{
    local res
    res=$(http <<< "$1")
    if [ -z "$res" ]; then
        echo ok
    elif grep -qE 'TOO_DEEP_AST|TOO_DEEP_RECURSION' <<< "$res"; then
        echo refused
    else
        echo "$res"
    fi
}

# The depth limit is 150 in debug and sanitizer builds, where the parser refuses an Array nested 75 times,
# and 300 in release builds, so the depths cross the limit of this build. Debug and sanitizer builds use
# only the lower depths: under TSan, recursions over a value nested about 150 times exceed the allowed stack.
# No depth is printed.
if [ "$(outcome "SELECT defaultValueOfTypeName(concat(repeat('Array(', 80), 'UInt8', repeat(')', 80))) FORMAT Null")" = refused ]; then
    DEPTHS=$(seq 70 80)
    DEEP_DEPTH=80
else
    DEPTHS="$(seq 70 80) $(seq 145 155)"
    DEEP_DEPTH=160
fi

echo "-- the boundary of CAST to Dynamic is the boundary of the type parser"

accepted=0
refused=0
matches=1
for n in $DEPTHS; do
    cast=$(outcome "SELECT CAST($(literal "$n") AS Dynamic) FORMAT Null")
    parser=$(outcome "SELECT defaultValueOfTypeName(concat(repeat('Array(', $n), 'UInt8', repeat(')', $n))) FORMAT Null")
    if [ "$cast" != "$parser" ]; then
        echo "depth $n: cast $cast, type parser $parser"
        matches=0
    fi
    [ "$cast" = ok ] && accepted=$((accepted + 1))
    [ "$cast" = refused ] && refused=$((refused + 1))
done
[ "$matches" = 1 ] && echo "cast boundary matches the type parser"
report_seen cast "$accepted" "$refused"

echo "-- accepted values are readable through remote and an external DISTINCT"
# The stream file names of a wide part contain the variant type names, which are too long without hashing.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_json (j JSON) ENGINE = MergeTree ORDER BY tuple() SETTINGS replace_long_file_name_to_hash = 1, max_file_name_length = 127;
    CREATE TABLE t_dyn (d Dynamic) ENGINE = MergeTree ORDER BY tuple() SETTINGS replace_long_file_name_to_hash = 1, max_file_name_length = 127;
"

function json_insert()
{
    echo "INSERT INTO t_json SELECT concat('{\"a\":', repeat('[', $1), '1', repeat(']', $1), '}') SETTINGS input_format_json_max_depth = 1000"
}

function dynamic_insert()
{
    echo "INSERT INTO t_dyn SELECT CAST($(literal "$1") AS Dynamic)"
}

# A refused insert has to report the new check.
function insert_all()
{
    local accepted=0 refused=0 res
    for n in $DEPTHS; do
        res=$(http <<< "$("$2" "$n")")
        if [ -z "$res" ]; then
            accepted=$((accepted + 1))
        elif grep -q 'nested too deep' <<< "$res"; then
            refused=$((refused + 1))
        else
            echo "$1: unexpected error: $res"
        fi
    done
    report_seen "$1" "$accepted" "$refused"
}

insert_all json json_insert
insert_all dynamic dynamic_insert

for t in t_json:j t_dyn:d; do
    table=${t%:*}
    column=${t#*:}
    $CLICKHOUSE_CLIENT -q "
        SELECT '$table remote read',
            (SELECT count() FROM (SELECT $column FROM remote('127.0.0.1', currentDatabase(), $table) SETTINGS prefer_localhost_replica = 0) WHERE NOT ignore($column))
            = (SELECT count() FROM $table);
        SELECT '$table external DISTINCT',
            (SELECT count() FROM (SELECT DISTINCT $column FROM $table) SETTINGS max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0)
            = (SELECT count() FROM $table);
    " 2>&1 | sed -E 's/^Code: [0-9]+\. DB::Exception: .*\(([A-Z_]+)\).*/\1/'
done

echo "-- a value deeper than the limit is refused on every path where its type is inferred or cast"
DEEP=$(literal "$DEEP_DEPTH")
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_json_deep (j JSON) ENGINE = Memory;
    CREATE TABLE t_json_shared_deep (j JSON(max_dynamic_paths = 0)) ENGINE = Memory;
    CREATE TABLE t_dyn_deep (d Dynamic) ENGINE = Memory;
"

function refused_with()
{
    local res code
    res=$(http)
    code=$(sed -n 's/^Code: \([0-9]*\)\..*/\1/p' <<< "$res" | head -n 1)
    if [ -z "$code" ]; then
        echo "$1 accepted"
    else
        $CLICKHOUSE_CLIENT -q "SELECT '$1', errorCodeToName($code), $(grep -q 'nested too deep' <<< "$res" && echo 1 || echo 0)"
    fi
}

refused_with "JSON, INSERT SELECT" <<< "INSERT INTO t_json_deep SELECT '{\"a\":$DEEP}' SETTINGS input_format_json_max_depth = 1000"
refused_with "JSON, JSONEachRow" <<< "INSERT INTO t_json_deep SETTINGS input_format_json_max_depth = 1000 FORMAT JSONEachRow {\"j\":{\"a\":$DEEP}}"
refused_with "JSON shared data, INSERT SELECT" <<< "INSERT INTO t_json_shared_deep SELECT '{\"a\":$DEEP}' SETTINGS input_format_json_max_depth = 1000"
refused_with "Dynamic, VALUES" <<< "INSERT INTO t_dyn_deep SETTINGS input_format_json_max_depth = 1000 VALUES ($DEEP)"
refused_with "Dynamic, JSONEachRow" <<< "INSERT INTO t_dyn_deep SETTINGS input_format_json_max_depth = 1000 FORMAT JSONEachRow {\"d\":$DEEP}"
refused_with "Dynamic, CAST" <<< "INSERT INTO t_dyn_deep SELECT CAST($DEEP AS Dynamic)"
refused_with "Dynamic, CAST from String" <<< "INSERT INTO t_dyn_deep SELECT CAST('$DEEP' AS Dynamic) SETTINGS cast_string_to_dynamic_use_inference = 1, input_format_json_max_depth = 1000"
$CLICKHOUSE_CLIENT -q "SELECT 'JSONExtract deep, shallow', JSONExtract('{\"a\":$DEEP}', 'a', 'Dynamic') IS NULL, JSONExtract('{\"a\":[[1]]}', 'a', 'Dynamic') IS NULL SETTINGS input_format_json_max_depth = 1000"
$CLICKHOUSE_CLIENT -q "SELECT 'rows stored', (SELECT count() FROM t_json_deep) + (SELECT count() FROM t_json_shared_deep) + (SELECT count() FROM t_dyn_deep)"

echo "-- stored rows with such a type are read and merged"
# Serialization v3 writes the variant types of a part in binary; v2 writes their names, which cannot be read back.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_stored (d Dynamic) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS replace_long_file_name_to_hash = 1, max_file_name_length = 127, dynamic_serialization_version = 'v3';
    -- RowBinary with binary-encoded types: the value [[...7...]] of an Array(...(UInt8)) nested $DEEP_DEPTH times is stored without type inference.
    INSERT INTO t_stored SELECT d FROM format(RowBinary, 'd Dynamic', unhex(concat(repeat('1E', $DEEP_DEPTH), '01', repeat('01', $DEEP_DEPTH), '07')));
    INSERT INTO t_stored SELECT d FROM format(RowBinary, 'd Dynamic', unhex(concat(repeat('1E', $DEEP_DEPTH), '01', repeat('01', $DEEP_DEPTH), '07')));
    OPTIMIZE TABLE t_stored FINAL;
    SELECT count(), length(toString(any(d))) = 2 * $DEEP_DEPTH + 1 FROM t_stored;
"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t_json;
    DROP TABLE t_dyn;
    DROP TABLE t_json_deep;
    DROP TABLE t_json_shared_deep;
    DROP TABLE t_dyn_deep;
    DROP TABLE t_stored;
"
