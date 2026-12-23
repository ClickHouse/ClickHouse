#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# no-ordinary-database: a rename in a database without UUIDs moves the table, and it is not done while an `INSERT` is running.
# no-replicated-database: the test is about two replicas of a table on one server, with the paths that the queries give.
# no-shared-merge-tree: the test is about the quorum of a `ReplicatedMergeTree` table.

# An `INSERT` with a quorum makes sure that the replica has not been activated again while the `INSERT` was waiting
# for the other replicas: it compares the versions of the nodes `is_active` and `host` of the replica in Keeper
# with the ones that it has read before. A rename of the table in a database with UUIDs does not activate the replica again,
# so it must not write the node `host`: the `INSERT` would fail with `UNKNOWN_STATUS_OF_INSERT`, though the data is inserted.
# The table keeps the name that the users know it by in a node of its own, and a rename writes that node.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/quorum"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE a (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/quorum', 'a') ORDER BY x;
    CREATE TABLE b (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/quorum', 'b') ORDER BY x;
    SYSTEM SYNC REPLICA b;
    SYSTEM STOP FETCHES b;
"

function host_version()
{
    $CLICKHOUSE_CLIENT -q "SELECT version FROM system.zookeeper WHERE path = '${path}/replicas/a' AND name = 'host'"
}

host_version_before=$(host_version)

# The `INSERT` waits for the second replica, which does not fetch the part. It prints the name of the error, if any.
$CLICKHOUSE_CLIENT --async_insert=0 --insert_quorum=2 --insert_quorum_parallel=0 --insert_quorum_timeout=300000 \
    --insert_keeper_fault_injection_probability=0 -q "INSERT INTO a VALUES (42)" 2>&1 \
    | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1 &

# Until the `INSERT` has written the part and waits for the quorum.
for _ in $(seq 1 3000)
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '${path}/quorum' AND name = 'status'")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    RENAME TABLE a TO renamed;
    SYSTEM START FETCHES b;
"

wait

echo "the rename has written the node host: $([ "$(host_version)" == "${host_version_before}" ] && echo no || echo yes)"

$CLICKHOUSE_CLIENT -q "
    SELECT 'renamed', x FROM renamed;
    SYSTEM SYNC REPLICA b;
    SELECT 'b', x FROM b;
"
