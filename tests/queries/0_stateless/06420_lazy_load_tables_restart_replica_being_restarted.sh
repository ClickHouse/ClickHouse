#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-distributed-plan
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced, and `SYSTEM RESTART REPLICA` takes a different path for it.
# no-distributed-plan: the task of the killed reader keeps sleeping and holds the table, https://github.com/ClickHouse/ClickHouse/issues/141488
#
# With `lazy_load_tables` the catalog keeps handing out the proxy of a loaded table while a query holds it,
# and `INSERT` locks the storage behind the proxy. `SYSTEM RESTART REPLICA` has to mark that storage as being
# restarted too, or an `INSERT` during the restart reaches a storage that is shut down and fails with
# `TABLE_IS_READ_ONLY`. A restart that fails must clear the mark again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
READER="${CLICKHOUSE_DATABASE}_reader"

kill_reader() {
    ${CLICKHOUSE_CLIENT} -q "KILL QUERY WHERE query_id = '${READER}' SYNC SETTINGS kill_throw_if_noop = 0 FORMAT Null" 2>/dev/null
}

cleanup() {
    kill_reader
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS \`${DB}\`" 2>/dev/null
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE \`${DB}\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`${DB}\`.t (id UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r1') ORDER BY id;
    INSERT INTO \`${DB}\`.t SELECT number FROM numbers(1000);
"

# Turns the table into a proxy again and starts a reader that loads it and holds the proxy until it is killed.
# A long sleep still checks every second whether the query has been killed, so the limit is lifted.
# The reader has to read the table itself, so parallel replicas are off for it.
hold_proxy() {
    ${CLICKHOUSE_CLIENT} -m -q "DETACH DATABASE \`${DB}\`; ATTACH DATABASE \`${DB}\`;"
    ${CLICKHOUSE_CLIENT} --query_id "${READER}" --function_sleep_max_microseconds_per_block 0 --enable_parallel_replicas 0 -q "
        SELECT sleepEachRow(1) FROM \`${DB}\`.t FORMAT Null" >/dev/null 2>&1 &
    for _ in {1..600}
    do
        [ "$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.processes WHERE query_id = '${READER}' AND read_rows > 0")" = 1 ] && break
        sleep 0.1
    done
}

insert_error() {
    ${CLICKHOUSE_CLIENT} --async_insert 0 -q "INSERT INTO \`${DB}\`.t VALUES (1000)" 2>&1 | grep -o -E 'TABLE_IS_[A-Z_]+' | head -1
}

hold_proxy

# The restart shuts the table down and then waits for the reader to release the proxy.
${CLICKHOUSE_CLIENT} -q "SYSTEM RESTART REPLICA \`${DB}\`.t" &
for _ in {1..600}
do
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT is_readonly FROM system.replicas WHERE database = '${DB}' AND table = 't'")" = 1 ] && break
    sleep 0.1
done

echo "during the restart: $(insert_error)"

kill_reader
wait

${CLICKHOUSE_CLIENT} -m -q "
    INSERT INTO \`${DB}\`.t VALUES (1000);
    SELECT 'after the restart:', count() FROM \`${DB}\`.t;
"

hold_proxy

${CLICKHOUSE_CLIENT} --lock_acquire_timeout 1 -q "SYSTEM RESTART REPLICA \`${DB}\`.t" 2>&1 | grep -o -F 'DEADLOCK_AVOIDED' | head -1

# The table is left shut down, which is not what this test is about. The mark must be gone.
echo "after a failed restart: $(insert_error | grep -c -F 'TABLE_IS_BEING_RESTARTED')"
