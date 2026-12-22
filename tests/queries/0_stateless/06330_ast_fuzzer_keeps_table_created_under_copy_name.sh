#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, memory-engine
# no-parallel: pauses the AST fuzzer cleanup of every session on a server-wide failpoint.
# no-fasttest: tests that run alone are kept out of the fast test.
# memory-engine: the copy and the table that replaces it keep their rows in memory.

# The server-side AST fuzzer drops a table it created in an `Ordinary` database by its name. If another session renames the
# copy away and creates its own table under that name before the cleanup, that table keeps its rows.

# Creation of a database with Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP=ast_fuzzer_pause_before_dropping_copies
DB="${CLICKHOUSE_DATABASE}_ordinary"
CLIENT="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0"

cleanup()
{
    $CLIENT --query "SYSTEM DISABLE FAILPOINT $FP" 2>/dev/null
    $CLIENT --query "SET ignore_drop_queries_probability = 0; DROP DATABASE IF EXISTS $DB SYNC"
}
trap cleanup EXIT

$CLIENT --allow_deprecated_database_ordinary 1 --query "CREATE DATABASE $DB ENGINE = Ordinary"

# Runs a fuzzed copy of the seed's CREATE until its cleanup, and sets `copy` to the copy that matches the condition $1.
start_fuzzed_create()
{
    $CLIENT --query "SET ignore_drop_queries_probability = 0; DROP TABLE IF EXISTS $DB.seed SYNC"
    $CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"

    $CLICKHOUSE_CLIENT --ast_fuzzer_any_query 1 --ast_fuzzer_runs 1 --query "CREATE TABLE $DB.seed (x UInt64) ENGINE = Memory" &
    seed_pid=$!
    $CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE" &
    wait_pid=$!

    # The cleanup pauses only after a fuzzed CREATE, and the fuzzed statement can also be skipped.
    while kill -0 $seed_pid 2>/dev/null && kill -0 $wait_pid 2>/dev/null; do
        sleep 0.05
    done

    copy=$($CLIENT --query "SELECT name FROM system.tables WHERE database = '$DB' AND startsWith(name, 'seed__fuzz_') $1")
}

finish_fuzzed_create()
{
    $CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
    wait $seed_pid $wait_pid
}

# The cleanup drops a copy that nothing else touched.
result="no copy"
for _ in {1..100}; do
    start_fuzzed_create ""
    finish_fuzzed_create
    if [ -n "$copy" ]; then
        result=$($CLIENT --query "EXISTS TABLE $DB.$copy")
        break
    fi
done
echo "$result"

# The fuzzer changes the copy's definition at random, so retry until one is created with the seed's definition.
result="no copy with the seed's definition"
for _ in {1..100}; do
    start_fuzzed_create "AND engine_full = 'Memory' AND name IN (
        SELECT table FROM system.columns WHERE database = '$DB'
        GROUP BY table HAVING groupArray((name, type, default_kind)) = [('x', 'UInt64', '')])"

    created=0
    if [ -n "$copy" ] \
        && $CLIENT --query "RENAME TABLE $DB.$copy TO $DB.moved" 2>/dev/null \
        && $CLIENT --query "CREATE TABLE $DB.$copy AS $DB.moved" \
        && $CLIENT --query "INSERT INTO $DB.$copy VALUES (42)"; then
        created=1
    fi

    finish_fuzzed_create

    if [ "$created" = 1 ]; then
        result=$($CLIENT --query "SELECT x FROM $DB.$copy")
        break
    fi
    $CLIENT --query "SET ignore_drop_queries_probability = 0; DROP TABLE IF EXISTS $DB.moved SYNC"
done
echo "$result"
