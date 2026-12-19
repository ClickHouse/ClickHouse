#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: pauses every INSERT with inline data on a server-wide failpoint.
# no-fasttest: tests that run alone are kept out of the fast test.

# The RETURNING query of an INSERT reads the inserted data with the structure the insert was built with,
# even if a concurrent ALTER adds a column or changes a type before the RETURNING query is built.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=insert_pause_before_reading_serialization_hints

cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
}
trap cleanup EXIT

# $1 = table, $2 = extra URL parameters, $3 = RETURNING query, $4 = inserted values, $5 = ALTER command
run_case()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"

    # Over HTTP the data is inlined into the query, so the INSERT pauses after its pipeline is built (not for an asynchronous insert).
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&enable_parsing_to_custom_serialization=1&async_insert=0&default_format=TSV$2" \
        --data-binary "INSERT INTO $1 RETURNING ($3) VALUES $4" &
    insert_pid=$!

    $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"
    $CLICKHOUSE_CLIENT --query "ALTER TABLE $1 $5"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"

    wait $insert_pid

    $CLICKHOUSE_CLIENT --query "$3 ORDER BY k"
}

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_returning_alter_mt;
    DROP TABLE IF EXISTS t_returning_alter_memory;
    DROP TABLE IF EXISTS t_returning_modify_mt;
    CREATE TABLE t_returning_alter_mt (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE t_returning_alter_memory (k UInt64, s String) ENGINE = Memory;
    CREATE TABLE t_returning_modify_mt (k UInt64, v UInt8) ENGINE = MergeTree ORDER BY k;
"

# A query shares one metadata of a MergeTree table between all its reads unless this is disabled.
MT_SETTINGS="&enable_shared_storage_snapshot_in_query=0"

run_case t_returning_alter_mt "$MT_SETTINGS" "SELECT * FROM t_returning_alter_mt" "(1, 'a')" "ADD COLUMN i UInt8"
run_case t_returning_alter_memory "" "SELECT * FROM t_returning_alter_memory" "(1, 'a')" "ADD COLUMN i UInt8"
run_case t_returning_modify_mt "$MT_SETTINGS" "SELECT k, v, toTypeName(v) FROM t_returning_modify_mt" "(1, 7)" \
    "MODIFY COLUMN v String SETTINGS alter_sync = 0, mutations_sync = 0"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE t_returning_alter_mt;
    DROP TABLE t_returning_alter_memory;
    DROP TABLE t_returning_modify_mt;
"
