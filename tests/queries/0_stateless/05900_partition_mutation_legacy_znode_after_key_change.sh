#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-shared-catalog
#
# `no-replicated-database` / `no-shared-merge-tree` / `no-shared-catalog`: the fixture edits the
# raw mutation znode of a `ReplicatedMergeTree` table at a known ZooKeeper path.
#
# A partition key type change is refused while a legacy multi-partition mutation znode (with
# `IN PARTITION <value>` literals) is pending (see `05220` and `05242`). During a rolling upgrade a
# replica of an older server version can still publish such a znode right after the type change is
# committed, and nothing in ZooKeeper can stop it. The literals of that entry no longer decode
# through the partition key, so its scope cannot be pinned. This must not make the table unloadable
# or apply the commands to other partitions: the mutation fails until it is killed, and the data
# stays intact.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_legacy_znode_after_key_change"
ZK_PATH="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$TABLE"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS $TABLE SYNC"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE $TABLE (p Enum8('a' = 1, 'b' = 2, 'c' = 3), n Int64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$TABLE', '1')
    PARTITION BY p ORDER BY tuple()"

${CLICKHOUSE_CLIENT} --query "INSERT INTO $TABLE VALUES ('a', 1), ('b', 2), ('c', 3)"

# The metadata-only type change is committed first.
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE MODIFY COLUMN p Int8 SETTINGS alter_sync = 2"

# The mutation is kept from running, so that the entry can be rewritten before it is executed.
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES $TABLE"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE UPDATE n = n + 100 IN PARTITION 1, 2 WHERE 1"

# Fabricate the entry of the older server version, which still had the `Enum8` key: rewrite the
# pinned `IN PARTITION ID '1', ID '2'` scope of the znode to the literals of the old key type.
# The commands text inside the znode keeps the quotes of the partition literals backslash-escaped,
# so the patterns are assembled with `char` (92 = backslash, 39 = quote).
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO system.zookeeper (name, path, value)
    SELECT name, path, replace(value,
        concat('IN PARTITION ID ', char(92, 39), '1', char(92, 39), ', ID ', char(92, 39), '2', char(92, 39)),
        concat('IN PARTITION ', char(92, 39), 'a', char(92, 39), ', ', char(92, 39), 'b', char(92, 39)))
    FROM system.zookeeper
    WHERE path = '$ZK_PATH/mutations'"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'legacy znodes:', count() FROM system.zookeeper
    WHERE path = '$ZK_PATH/mutations'
      AND value LIKE concat('%IN PARTITION ', char(92, 39), 'a', char(92, 39), ', ', char(92, 39), 'b', char(92, 39), '%')"

# Simulate a restart so that the legacy entry is read back from ZooKeeper: the table is loaded.
${CLICKHOUSE_CLIENT} --query "DETACH TABLE $TABLE"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE $TABLE"

# The mutation cannot be executed: wait until it reports a failure.
for _ in $(seq 1 600)
do
    failed=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.mutations
        WHERE database = currentDatabase() AND table = '$TABLE' AND NOT is_done AND latest_fail_reason != ''")
    [ "$failed" = "1" ] && break
    sleep 0.1
done
echo "failing legacy mutations: $failed"

# No partition is mutated, and the table is readable.
${CLICKHOUSE_CLIENT} --query "SELECT p, n FROM $TABLE ORDER BY p, n"

${CLICKHOUSE_CLIENT} --query "KILL MUTATION WHERE database = currentDatabase() AND table = '$TABLE' SYNC FORMAT Null"

# After the mutation is killed the table works as usual.
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE UPDATE n = n + 10 IN PARTITION 1 WHERE 1 SETTINGS mutations_sync = 2"
${CLICKHOUSE_CLIENT} --query "SELECT p, n FROM $TABLE ORDER BY p, n"

${CLICKHOUSE_CLIENT} --query "DROP TABLE $TABLE SYNC"
