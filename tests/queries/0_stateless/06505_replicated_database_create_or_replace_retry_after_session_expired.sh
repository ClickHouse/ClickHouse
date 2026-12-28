#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# Tag no-fasttest: a test that arms a global failpoint must run alone, and such tests are kept out of the fast test.
# Tag no-parallel: the failpoint is global, and SYSTEM RECONNECT ZOOKEEPER ends the Keeper session of the whole server.
# Tag no-replicated-database: the test creates its own two replicas of a `Replicated` database.

# A replica of a `Replicated` database retries a failed DDL entry with the same UUID. If `CREATE OR REPLACE TABLE`
# fails on the replica after it created the temporary table, the retry must not fail with TABLE_ALREADY_EXISTS
# because the temporary table of the failed attempt still waits in the queue of dropped tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ZK_PATH="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
FAILPOINT="create_or_replace_before_rename"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS $DB1 SYNC"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS $DB2 SYNC"
}
trap cleanup EXIT

for engine in MergeTree ReplicatedMergeTree; do
    DB1="${CLICKHOUSE_DATABASE}_${engine}_1"
    DB2="${CLICKHOUSE_DATABASE}_${engine}_2"

    # The second replica is detached, so that it executes the entry later and alone.
    $CLICKHOUSE_CLIENT -q "CREATE DATABASE $DB2 ENGINE = Replicated('$ZK_PATH/$engine', 's1', 'r2')"
    $CLICKHOUSE_CLIENT -q "DETACH DATABASE $DB2"

    $CLICKHOUSE_CLIENT -q "CREATE DATABASE $DB1 ENGINE = Replicated('$ZK_PATH/$engine', 's1', 'r1')"
    # The entry sends this setting to the second replica. With 1 the bug does not reproduce.
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --database_atomic_wait_for_drop_and_detach_synchronously 0 \
        -q "CREATE OR REPLACE TABLE $DB1.t (k UInt64) ENGINE = $engine ORDER BY k"
    # On one server both replicas of the table would use the same UUID and data directory.
    $CLICKHOUSE_CLIENT -q "DROP DATABASE $DB1 SYNC"

    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT"
    $CLICKHOUSE_CLIENT -q "ATTACH DATABASE $DB2"
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"

    # The paused query keeps the old session, so its rename fails with "Session expired", and the entry is retried.
    $CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"
    $CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT $FAILPOINT"

    exists=0
    for _ in $(seq 1 120); do
        exists=$($CLICKHOUSE_CLIENT -q "EXISTS TABLE $DB2.t")
        [ "$exists" = "1" ] && break
        sleep 0.5
    done
    echo "$engine table exists: $exists"

    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT -q "
        SELECT '$engine', countIf(exception_code = 999) > 0 AS keeper_exception, countIf(exception_code = 57) AS table_already_exists
        FROM system.query_log
        WHERE event_date >= yesterday() AND type != 'QueryStart' AND query LIKE '%CREATE OR REPLACE TABLE $DB2.t %'"

    cleanup
done
