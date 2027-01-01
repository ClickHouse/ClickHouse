#!/usr/bin/env bash
# Tags: no-parallel

# Dictionaries that run their source query in other threads (`dictionary_use_async_executor`) and whose source calls `dictGet`
# on itself (d) or on each other (a and b) once the switch is on: their reload ends with the circular dependency error
# instead of waiting for itself forever, after `SYSTEM START RELOAD DICTIONARIES`, after `SYSTEM RELOAD DICTIONARIES`,
# and on the first load (e). Every wait is bounded, so a regression fails instead of hanging.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

# Reloads are stopped server-wide: never leave them stopped, even when the test fails.
trap '$CLICKHOUSE_CLIENT --query "SYSTEM START RELOAD DICTIONARIES"' EXIT

# Creates dictionary $1 whose source looks up $2, by a literal name or, for a cycle between dictionaries, by a `WITH` alias:
# `CREATE DICTIONARY` refuses a cycle between dictionaries it sees in a literal name.
function create_dictionary()
{
    local looked_up=other
    [ "$3" == literal ] && looked_up="\\'${CLICKHOUSE_DATABASE}.$2\\'"
    $CLICKHOUSE_CLIENT --query "
        CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.$1 (id UInt64, val UInt64)
        PRIMARY KEY id
        SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default'
            QUERY 'WITH \'${CLICKHOUSE_DATABASE}.$2\' AS other
                SELECT id, if(flag = 0, toUInt64(100), dictGetUInt64($looked_up, \'val\', id)) AS val FROM ${CLICKHOUSE_DATABASE}.switch'))
        LAYOUT(HASHED())
        LIFETIME(0)
        SETTINGS(dictionary_use_async_executor = 1, max_threads = 2, short_circuit_function_evaluation = 'force_enable')"
}

$CLICKHOUSE_CLIENT --query "CREATE TABLE ${CLICKHOUSE_DATABASE}.switch (id UInt64, flag UInt8) ENGINE = Memory"
$CLICKHOUSE_CLIENT --query "INSERT INTO ${CLICKHOUSE_DATABASE}.switch VALUES (1, 0)"
create_dictionary d d literal
create_dictionary a b alias
create_dictionary b a alias

function values()
{
    $CLICKHOUSE_CLIENT --query "SELECT '$1', dictGet('${CLICKHOUSE_DATABASE}.a', 'val', toUInt64(1)),
        dictGet('${CLICKHOUSE_DATABASE}.b', 'val', toUInt64(1)), dictGet('${CLICKHOUSE_DATABASE}.d', 'val', toUInt64(1))"
}

# Waits up to 60 s for the reloads to end, then shows how they ended.
function statuses()
{
    for ((i = 0; i < 120; ++i)); do
        if [ "$($CLICKHOUSE_CLIENT --query "SELECT countIf(status IN ('LOADING', 'LOADED_AND_RELOADING')) FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}'")" == "0" ]; then
            break
        fi
        sleep 0.5
    done
    # In a cycle between dictionaries only the reload whose wait closes the cycle fails, a or b depending on timing,
    # and the other one is built from its previous version.
    $CLICKHOUSE_CLIENT --query "
        SELECT '$1', arraySort(groupArray((name, status))), countIf(name IN ('a', 'b') AND failed), countIf(name = 'd' AND failed)
        FROM
        (
            SELECT name, status, position(last_exception, 'Circular dependency detected') > 0 AS failed
            FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}'
        )"
}

values initial
$CLICKHOUSE_CLIENT --query "TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.switch"
$CLICKHOUSE_CLIENT --query "INSERT INTO ${CLICKHOUSE_DATABASE}.switch VALUES (1, 1)"

# The reloads are blocked while stopped, then requeued together. The previous versions stay loaded.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP RELOAD DICTIONARIES"
for name in a b d; do
    $CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY '${CLICKHOUSE_DATABASE}.$name'"
done
$CLICKHOUSE_CLIENT --query "SYSTEM START RELOAD DICTIONARIES"
statuses start
values start

# A bulk reload returns, with an error since some reloads fail.
rc=0
timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARIES" > /dev/null 2>&1 || rc=$?
echo "bulk reload returned: $([ "$rc" != 124 ] && echo 1 || echo 0)"
statuses reload
values reload

# The first load of a dictionary that needs itself fails.
create_dictionary e e literal
rc=0
out=$(timeout 60 $CLICKHOUSE_CLIENT --query "SELECT dictGet('${CLICKHOUSE_DATABASE}.e', 'val', toUInt64(1))" 2>&1) || rc=$?
echo "first load returned: $([ "$rc" != 124 ] && echo 1 || echo 0), circular dependency: $(grep -c -m1 'Circular dependency detected' <<< "$out" || true)"

$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.e"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.d"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.a"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.b"
$CLICKHOUSE_CLIENT --query "DROP TABLE ${CLICKHOUSE_DATABASE}.switch"
