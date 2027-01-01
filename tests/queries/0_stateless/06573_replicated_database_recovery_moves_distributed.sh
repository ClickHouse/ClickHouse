#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-fasttest
# Tag zookeeper: the test uses a Replicated database and rewrites its Keeper nodes.
# Tag no-replicated-database: the test creates its own Replicated database and forces it through replica recovery.
# Tag no-fasttest: needs Keeper.

# Replica recovery of a Replicated database moves a Distributed table whose definition differs from Keeper to the
# broken tables database and re-creates it from Keeper. The rows queued in the moved table are not lost.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_rdb"
ZK_PATH="/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/rdb"
CLIENT="${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none"
# The queries that rewrite Keeper nodes must run as written (the stress profile fuzzes every query).
ZK_WRITER="${CLICKHOUSE_CLIENT} --ast_fuzzer_runs=0 --ast_fuzzer_any_query=0"

# Recovery rewrites the replica digest as its last step.
function recovered()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT value != '42' FROM system.zookeeper WHERE path = '${ZK_PATH}/replicas/s1|r1' AND name = 'digest'"
}

${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB} SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB}_broken_tables SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB}_broken_replicated_tables SYNC"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${DB} ENGINE = Replicated('${ZK_PATH}', 's1', 'r1')"

# The target table does not exist yet, so the inserted row stays in the queue.
${CLIENT} -q "
    CREATE TABLE ${DB}.dist (x UInt32)
    ENGINE = Distributed(test_shard_localhost, ${CLICKHOUSE_DATABASE}, target)
    SETTINGS flush_on_detach = 0"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${DB}.dist SETTINGS prefer_localhost_replica = 0, distributed_foreground_insert = 0 VALUES (1)"

# What the other replicas would have after an ALTER this replica missed.
${ZK_WRITER} -q "
    INSERT INTO system.zookeeper (path, name, value)
    SELECT path, name, concat(trimRight(value), '\nCOMMENT \'altered\'\n') FROM system.zookeeper
    WHERE path = '${ZK_PATH}/metadata' AND name = 'dist'"

# The digest 42 makes the replica recover itself when the database is attached.
${ZK_WRITER} -q "INSERT INTO system.zookeeper (path, name, value) VALUES ('${ZK_PATH}/replicas/s1|r1', 'digest', '42')"
${CLICKHOUSE_CLIENT} -q "DETACH DATABASE ${DB}"
${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE ${DB}"
for _ in {1..240}; do
    [ "$(recovered)" = "1" ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} -q "SELECT 'recovered', $(recovered)"
${CLICKHOUSE_CLIENT} -q "SELECT 'dist', comment FROM system.tables WHERE database = '${DB}' AND name = 'dist'"
${CLICKHOUSE_CLIENT} -q "SELECT 'moved to broken tables', count() FROM system.tables WHERE database = '${DB}_broken_tables' AND engine = 'Distributed'"
${CLICKHOUSE_CLIENT} -q "SELECT 'queued files of the moved table', sum(data_files) FROM system.distribution_queue WHERE database = '${DB}_broken_tables'"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE target (x UInt32) ENGINE = MergeTree ORDER BY x"
MOVED=$(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${DB}_broken_tables' AND engine = 'Distributed'")
[ -n "$MOVED" ] && ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH DISTRIBUTED ${DB}_broken_tables.${MOVED}"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows sent by the moved table', count() FROM target"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${DB} SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB}_broken_tables SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB}_broken_replicated_tables SYNC"
${CLICKHOUSE_CLIENT} -q "DROP TABLE target"
