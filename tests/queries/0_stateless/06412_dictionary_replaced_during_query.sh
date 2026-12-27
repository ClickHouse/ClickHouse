#!/usr/bin/env bash
# Tags: no-ordinary-database
# Tag no-ordinary-database: EXCHANGE DICTIONARIES needs an Atomic database

# A dictionary function fixes its result type at analysis, but resolves the dictionary again for every block.
# A dictionary replaced during the query by one with other types must fail the query with TYPE_MISMATCH,
# never return a column of the other type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${DB}.t_u (k UInt64, v UInt64) ENGINE = Memory;
    INSERT INTO ${DB}.t_u SELECT number, number FROM numbers(16);
    CREATE TABLE ${DB}.t_s (k UInt64, v String) ENGINE = Memory;
    INSERT INTO ${DB}.t_s SELECT number, toString(number) FROM numbers(16);
    CREATE TABLE ${DB}.t_sk (k String, v UInt64) ENGINE = Memory;
    INSERT INTO ${DB}.t_sk SELECT toString(number), number FROM numbers(16);
    CREATE TABLE ${DB}.t_tuple (k UInt64, j JSON(a Tuple(Array(UInt64), Array(UInt64)))) ENGINE = Memory;
    INSERT INTO ${DB}.t_tuple SELECT number, '{\"a\":[[],[]]}' FROM numbers(256);
    CREATE TABLE ${DB}.t_num (k UInt64, j JSON(a UInt64)) ENGINE = Memory;
    INSERT INTO ${DB}.t_num SELECT number, '{\"a\":1}' FROM numbers(256);
    CREATE TABLE ${DB}.t_nb_s (ngram String, class_id String, count UInt64) ENGINE = Memory;
    INSERT INTO ${DB}.t_nb_s VALUES ('good', '0', 10), ('bad', '1', 10);
    CREATE TABLE ${DB}.t_nb_u (ngram String, class_id UInt32, count UInt64) ENGINE = Memory;
    INSERT INTO ${DB}.t_nb_u VALUES ('good', 0, 10), ('bad', 1, 10);
"

FLAT_U="CREATE OR REPLACE DICTIONARY ${DB}.d (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_u' DB '${DB}')) LAYOUT(FLAT()) LIFETIME(0)"
FLAT_S="CREATE OR REPLACE DICTIONARY ${DB}.d (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_s' DB '${DB}')) LAYOUT(FLAT()) LIFETIME(0)"
FLAT_TUPLE="CREATE OR REPLACE DICTIONARY ${DB}.d (k UInt64, j JSON(a Tuple(Array(UInt64), Array(UInt64)))) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_tuple' DB '${DB}')) LAYOUT(FLAT()) LIFETIME(0)"
FLAT_NUM="CREATE OR REPLACE DICTIONARY ${DB}.d (k UInt64, j JSON(a UInt64)) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_num' DB '${DB}')) LAYOUT(FLAT()) LIFETIME(0)"
HASHED_U="CREATE OR REPLACE DICTIONARY ${DB}.d (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_u' DB '${DB}')) LAYOUT(HASHED()) LIFETIME(0)"
HASHED_SK="CREATE OR REPLACE DICTIONARY ${DB}.d (k String, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_sk' DB '${DB}')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0)"
NB_S="CREATE OR REPLACE DICTIONARY ${DB}.d (ngram String, class_id String, count UInt64) PRIMARY KEY ngram SOURCE(CLICKHOUSE(TABLE 't_nb_s' DB '${DB}')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0)"
NB_U="CREATE OR REPLACE DICTIONARY ${DB}.d (ngram String, class_id UInt32 DEFAULT 0, count UInt64 DEFAULT 0) PRIMARY KEY ngram SOURCE(CLICKHOUSE(TABLE 't_nb_u' DB '${DB}')) LAYOUT(NAIVE_BAYES(class_attribute 'class_id' n 1 mode 'token' alpha 1.0)) LIFETIME(0)"

SETTINGS="SETTINGS max_block_size = 10, max_threads = 1, max_execution_time = 20 FORMAT TSV"

function read_rows()
{
    $CLICKHOUSE_CLIENT -q "SELECT read_rows FROM system.processes WHERE query_id = '$1'"
}

# Waits until the query has read at least $3 rows, or the query is gone.
function wait_read_rows()
{
    local query_id=$1 pid=$2 min_rows=$3 rows
    for _ in {1..600}; do
        kill -0 "$pid" 2>/dev/null || return
        rows=$(read_rows "$query_id")
        [ -n "$rows" ] && [ "$rows" -ge "$min_rows" ] && return
        sleep 0.1
    done
}

# run_case NAME CREATE_DDL QUERY CHANGE: runs QUERY on dictionary d, changes d once QUERY reads blocks,
# prints whether QUERY returned rows and the error of QUERY.
# A CHANGE that is a dictionary DDL creates d2 before QUERY starts, and the change is EXCHANGE of d and d2.
# EXCHANGE keeps both dictionaries loaded. CREATE OR REPLACE drops the old one, so a block that has just
# resolved the name to it can fail with BAD_ARGUMENTS (dictionary not found) instead.
function run_case()
{
    local name=$1 create=$2 query=$3 change=$4
    local query_id="${DB}_${name}" out="${CLICKHOUSE_TMP}/${name}.out"

    local reload=0
    [[ "$change" == *"SYSTEM RELOAD DICTIONARY"* ]] && reload=1

    $CLICKHOUSE_CLIENT -q "$create"
    local from="${DB}.d (" to="${DB}.d2 ("
    [ "$reload" -eq 1 ] || $CLICKHOUSE_CLIENT -q "${change/"$from"/$to}"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query $SETTINGS" > "$out" 2>&1 &
    local pid=$!
    # With 10-row blocks, 50 rows read means the earlier blocks already went through the dictionary function.
    wait_read_rows "$query_id" "$pid" 50

    if [ "$reload" -eq 0 ]; then
        $CLICKHOUSE_CLIENT -q "EXCHANGE DICTIONARIES ${DB}.d AND ${DB}.d2"
    else
        $CLICKHOUSE_CLIENT -q "$change"
        # Several more blocks from the reloaded dictionary, then stop the query.
        local rows
        rows=$(read_rows "$query_id")
        wait_read_rows "$query_id" "$pid" $(( ${rows:-0} + 60 ))
        $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
    fi
    wait "$pid"

    local error served
    error=$(grep -m1 'Code: ' "$out" | grep -oE '\([A-Z_]+\)' | tail -1 | tr -d '()')
    served=$(grep -c '^row' "$out")
    if [ "$reload" -eq 1 ]; then
        local first last
        first=$(awk -F'\t' '$1 == "row" { print $2; exit }' "$out")
        last=$(awk -F'\t' '$1 == "row" { v = $2 } END { print v }' "$out")
        echo "$name: $([ -n "$first" ] && [ "$first" -lt 100 ] && echo 'old values first' || echo 'old values not first'), $([ -n "$last" ] && [ "$last" -ge 100 ] && echo 'new values last' || echo 'new values not last'), ${error:-no error}"
    else
        echo "$name: $([ "$served" -gt 0 ] && echo served || echo 'not served'), ${error:-no error}"
    fi
}

run_case A "$FLAT_U" "SELECT 'row', dictGet('${DB}.d', 'v', toNullable(number % 16 + sleepEachRow(0.01))) FROM system.numbers" "$FLAT_S"
run_case B "$FLAT_TUPLE" "SELECT 'row', e.a FROM (SELECT dictGet('${DB}.d', 'j', toNullable(number % 256 + sleepEachRow(0.01))) AS e FROM system.numbers)" "$FLAT_NUM"
run_case C "$FLAT_U" "SELECT 'row', dictGetOrNull('${DB}.d', 'v', number % 16 + sleepEachRow(0.01)) FROM system.numbers" "$FLAT_S"
run_case D "$HASHED_U" "SELECT 'row', dictGetKeys('${DB}.d', 'v', number % 16 + sleepEachRow(0.01)) FROM system.numbers" "$HASHED_SK"
run_case E "$NB_S" "SELECT 'row', dictGet('${DB}.d', 'class_id', concat('good ', toString(number % 3 + sleepEachRow(0.01)))) FROM system.numbers" "$NB_U"
run_case F "$FLAT_U" "SELECT 'row', dictGet('${DB}.d', 'v', toNullable(number % 16 + sleepEachRow(0.01))) FROM system.numbers" "TRUNCATE TABLE ${DB}.t_u; INSERT INTO ${DB}.t_u SELECT number, number + 100 FROM numbers(16); SYSTEM RELOAD DICTIONARY ${DB}.d"

$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY ${DB}.d;
    DROP DICTIONARY ${DB}.d2;
    DROP TABLE ${DB}.t_u;
    DROP TABLE ${DB}.t_s;
    DROP TABLE ${DB}.t_sk;
    DROP TABLE ${DB}.t_tuple;
    DROP TABLE ${DB}.t_num;
    DROP TABLE ${DB}.t_nb_s;
    DROP TABLE ${DB}.t_nb_u;
"
