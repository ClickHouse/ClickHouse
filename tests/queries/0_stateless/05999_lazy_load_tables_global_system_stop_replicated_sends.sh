#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree, zookeeper, no-fasttest
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced, and it keeps parts elsewhere.
# no-fasttest: replicated tables are slow to create and drop in the fast test, which limits a new test to 15 seconds.

# A global `SYSTEM STOP REPLICATED SENDS` does not load the tables of a database with `lazy_load_tables`, but a replica
# loaded later must not send parts until `SYSTEM START REPLICATED SENDS`. A `ReplicatedMergeTree` creates the endpoint
# that sends parts only in `startup`, so the lock taken before `startup` has to apply to it.
# The global commands are run by a user who holds `SYSTEM REPLICATED SENDS` only on the test database: the tables of
# other databases are skipped, so the test does not stop the sends of concurrently running tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"

cleanup() {
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS \`$DB\` SYNC" 2>/dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS \`$USER\`" 2>/dev/null
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    GRANT SYSTEM REPLICATED SENDS ON \`$DB\`.* TO \`$USER\`;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$DB/t', 'r1') ORDER BY x;
    CREATE TABLE \`$DB\`.r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$DB/t', 'r2') ORDER BY x;
"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP REPLICATED SENDS"
$CLICKHOUSE_CLIENT -q "SELECT 'stopped', name, is_loaded FROM system.tables WHERE database = '$DB' ORDER BY name"

# Both replicas are loaded after the stop. The part inserted into `r1` cannot be sent to `r2`.
$CLICKHOUSE_CLIENT -q "INSERT INTO \`$DB\`.r1 VALUES (1)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM \`$DB\`.r2" > /dev/null

# Wait until `r2` has tried to fetch the part and failed.
for _ in {1..600}; do
    tries=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.replication_queue
        WHERE database = '$DB' AND table = 'r2' AND type = 'GET_PART' AND num_tries > 0 AND last_exception != ''")
    [ "$tries" -ge 1 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT 'fetch failed', count() FROM system.replication_queue WHERE database = '$DB' AND table = 'r2' AND type = 'GET_PART' AND last_exception != ''"
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count() FROM \`$DB\`.r2"

$CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START REPLICATED SENDS"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA \`$DB\`.r2"
$CLICKHOUSE_CLIENT -q "SELECT 'rows', count() FROM \`$DB\`.r2"
