#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-shared-catalog
#
# `no-replicated-database` / `no-shared-merge-tree` / `no-shared-catalog`: the fixture edits the
# raw mutation znode of a `ReplicatedMergeTree` table at a known ZooKeeper path.
#
# A replicated mutation znode written by an older server version scopes its commands with the
# original `IN PARTITION <value>` literals, and when it spans several partitions its scope can only
# be recovered by decoding the literals through the partition key (see `05220`). Adding or removing
# the `LowCardinality` wrapper of a partition key column changes neither the decoding of the
# literals nor the partition ids, so both directions are accepted while such an entry is pending.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_legacy_znode_low_cardinality"
ZK_PATH="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$TABLE"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS $TABLE SYNC"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE $TABLE (p LowCardinality(String), n Int64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$TABLE', '1')
    PARTITION BY p ORDER BY tuple()"

${CLICKHOUSE_CLIENT} --query "INSERT INTO $TABLE VALUES ('a', 1), ('b', 2), ('c', 3)"

function partition_id()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT DISTINCT partition_id FROM system.parts
        WHERE database = currentDatabase() AND table = '$TABLE' AND active AND partition = '$1'"
}

ID_A=$(partition_id a)
ID_B=$(partition_id b)

# The mutation fails on every part it applies to, so it stays pending without relying on
# `SYSTEM STOP MERGES` (which does not survive the DETACH / ATTACH below).
${CLICKHOUSE_CLIENT} --query "
    ALTER TABLE $TABLE UPDATE n = throwIf(n > 0, 'keep the mutation pending') IN PARTITION 'a', 'b' WHERE 1"

# Fabricate the legacy format: rewrite the pinned `IN PARTITION ID '...', ID '...'` scope of the znode
# back to the original literals, as an older server version would have written it. The commands
# text inside the znode keeps the quotes of the partition literals backslash-escaped, so the
# patterns are assembled with `char` (92 = backslash, 39 = quote) instead of fighting shell escaping.
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO system.zookeeper (name, path, value)
    SELECT name, path, replace(value,
        concat('IN PARTITION ID ', char(92, 39), '$ID_A', char(92, 39), ', ID ', char(92, 39), '$ID_B', char(92, 39)),
        concat('IN PARTITION ', char(92, 39), 'a', char(92, 39), ', ', char(92, 39), 'b', char(92, 39)))
    FROM system.zookeeper
    WHERE path = '$ZK_PATH/mutations'"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'legacy znodes:', count() FROM system.zookeeper
    WHERE path = '$ZK_PATH/mutations'
      AND value LIKE concat('%IN PARTITION ', char(92, 39), 'a', char(92, 39), ', ', char(92, 39), 'b', char(92, 39), '%')"

# Simulate a restart so that the legacy entry is read back from ZooKeeper.
${CLICKHOUSE_CLIENT} --query "DETACH TABLE $TABLE"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE $TABLE"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'pending legacy mutations:', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = '$TABLE' AND NOT is_done"

# The data of the parts in the partitions 'a' and 'b' is converted by a mutation that is queued behind
# the pending legacy one, so the queries do not wait for it, and only the metadata change is awaited.
function wait_for_type()
{
    local type
    for _ in $(seq 1 600)
    do
        type=$(${CLICKHOUSE_CLIENT} --query "
            SELECT type FROM system.columns WHERE database = currentDatabase() AND table = '$TABLE' AND name = 'p'")
        [ "$type" = "$1" ] && break
        sleep 0.1
    done
    echo "$type"
}

# Removing the wrapper is accepted while the legacy multi-partition entry is pending.
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE MODIFY COLUMN p String SETTINGS alter_sync = 0" 2>&1 \
    | grep -o "ALTER_OF_COLUMN_IS_FORBIDDEN" | head -n 1
wait_for_type "String"

# Adding it back is accepted as well. Its metadata change is applied after the data of the previous
# `ALTER` is converted, that is after the legacy mutation is gone.
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE MODIFY COLUMN p LowCardinality(String) SETTINGS alter_sync = 0" 2>&1 \
    | grep -o "ALTER_OF_COLUMN_IS_FORBIDDEN" | head -n 1

${CLICKHOUSE_CLIENT} --query "
    SELECT 'pending legacy mutations:', count() FROM system.mutations
    WHERE database = currentDatabase() AND table = '$TABLE' AND NOT is_done AND command LIKE '%throwIf%'"

# The literals of the legacy entry still decode through the changed key.
${CLICKHOUSE_CLIENT} --query "
    KILL MUTATION WHERE database = currentDatabase() AND table = '$TABLE' AND command LIKE '%throwIf%' SYNC FORMAT Null"

wait_for_type "LowCardinality(String)"

${CLICKHOUSE_CLIENT} --query "ALTER TABLE $TABLE UPDATE n = n + 10 IN PARTITION 'a' WHERE 1 SETTINGS mutations_sync = 2"
${CLICKHOUSE_CLIENT} --query "SELECT p, n FROM $TABLE ORDER BY p, n"

${CLICKHOUSE_CLIENT} --query "DROP TABLE $TABLE SYNC"
