#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-ordinary-database
# Tag no-fasttest: creates custom object-storage disks
# Tag no-replicated-database: every replica of the database would create the table on the same disk root
# Tag no-shared-merge-tree: the test is about another table engine
# Tag no-ordinary-database: the tables are dropped with SYNC while their parts are in use

# Two replicas of a `SimpleReplicatedMergeTree` table keep their data on the same storage: one replica writes to it,
# and the disk of the other replica is read-only. The second replica cannot fetch, merge or mutate parts.
# It finds the parts of the common set that the first replica has written to the storage and uses them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress test fuzzes DDL and ignores some DROPs: an undropped table would keep the disk root, and the next run could not create the table on it.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_simple_replicated_merge_tree=1 --ast_fuzzer_any_query=0 --ignore_drop_queries_probability=0"

disk_path="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"

function table_def()
{
    local name=$1 replica=$2 disk_options=$3
    echo "$name (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/shared_storage', '${replica}') ORDER BY key PARTITION BY key % 2
    SETTINGS table_disk = true, disk = disk(
        name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}', ${disk_options}
        type = object_storage, object_storage_type = local, metadata_type = plain_rewritable, path = '${disk_path}')"
}

function compare_parts()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT 'different parts', table, name, rows FROM system.parts
        WHERE database = currentDatabase() AND active AND (name, rows) NOT IN
            (SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND active GROUP BY name, rows HAVING count() = 2)
        ORDER BY ALL"
}

${CLICKHOUSE_CLIENT} --query "CREATE TABLE $(table_def writer w)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number, 'a' FROM numbers(10)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number, 'b' FROM numbers(10, 10)"

echo '-- a replica is created on the storage that already has the parts'
${CLICKHOUSE_CLIENT} --query "CREATE TABLE $(table_def reader r 'read_only = true,')"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key) FROM reader"
compare_parts

echo '-- the replica on the read-only disk is shown as read-only, and it is not a leader, although it has a session with Keeper'
${CLICKHOUSE_CLIENT} --query "
    SELECT table, is_readonly, is_leader, can_become_leader, isNotNull(readonly_start_time), is_session_expired
    FROM system.replicas WHERE database = currentDatabase() ORDER BY table"

echo '-- new parts'
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number, 'c' FROM numbers(20, 10)"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key) FROM reader"
compare_parts

echo '-- a merge'
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE writer FINAL"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), count(DISTINCT _part) FROM reader"
compare_parts

echo '-- a mutation is done when the reader also has its result'
${CLICKHOUSE_CLIENT} --mutations_sync 2 --query "ALTER TABLE writer UPDATE value = 'updated' WHERE key < 5"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key) FROM reader WHERE value = 'updated'"
compare_parts

echo '-- an ALTER of the structure'
${CLICKHOUSE_CLIENT} --alter_sync 2 --query "ALTER TABLE writer ADD COLUMN x UInt8 DEFAULT 7"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number, 'd', 1 FROM numbers(30, 10)"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), sum(x) FROM reader"

echo '-- the reader does not write'
${CLICKHOUSE_CLIENT} --query "INSERT INTO reader SELECT number, 'e', 1 FROM numbers(40, 10)" 2>&1 | grep -o -m1 'TABLE_IS_PERMANENTLY_READ_ONLY'

echo '-- the reader does not change the table through Keeper either'
for query in \
    "ALTER TABLE reader DROP PARTITION 1" \
    "ALTER TABLE reader UPDATE value = 'reader' WHERE 1" \
    "ALTER TABLE reader ADD COLUMN y UInt8" \
    "OPTIMIZE TABLE reader FINAL" \
    "TRUNCATE TABLE reader"
do
    echo "$query: $(${CLICKHOUSE_CLIENT} --query "$query" 2>&1 | grep -o -m1 'TABLE_IS_PERMANENTLY_READ_ONLY')"
done
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), sum(x) FROM writer"

echo '-- the reader is restarted'
${CLICKHOUSE_CLIENT} --query "DETACH TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "INSERT INTO writer SELECT number, 'f', 2 FROM numbers(40, 10)"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE writer FINAL"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE reader"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), sum(x) FROM reader"
compare_parts

echo '-- a partition is removed'
${CLICKHOUSE_CLIENT} --query "ALTER TABLE writer DROP PARTITION 1"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA reader"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), sum(x) FROM reader"
compare_parts

echo '-- the data remains when the reader is dropped'
${CLICKHOUSE_CLIENT} --query "DROP TABLE reader SYNC"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(key), sum(x) FROM writer"

${CLICKHOUSE_CLIENT} --query "DROP TABLE writer SYNC"
