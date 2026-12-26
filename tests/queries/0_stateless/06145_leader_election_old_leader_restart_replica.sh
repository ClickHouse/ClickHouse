#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# zookeeper: the test edits the `leader_election` node of a replicated table in Keeper by hand.
# no-shared-merge-tree: `leader_election` is a `ReplicatedMergeTree` node that the substituted engine never creates.
# no-replicated-database: the node is addressed by the table's literal ZooKeeper path, which a `Replicated` database rewrites.
# no-simple-replicated-merge-tree: `SimpleReplicatedMergeTree` has no `leader_election` node.

# A replica that finds a leader of a version before 20.6 in Keeper refuses to start (`zkutil::checkNoOldLeaders`).
# `CREATE TABLE` reports that, and the table stays registered. When such a table is started again by
# `SYSTEM RESTART REPLICA` or by `ATTACH`, the startup runs in the attach thread, which reports nothing
# and leaves the table in readonly mode. The exception used to be of a type that the attach thread does not expect:
# it left the background task, so the query waited for the first attempt of the startup forever,
# and a build with assertions terminated the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

zk_root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_old_r2 SYNC; DROP TABLE IF EXISTS t_old SYNC"

# The path is spelled out instead of using `$zk_root`, so that the style check sees the prefix.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_old (x UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/old', 'r1') ORDER BY x
    SETTINGS replicated_can_become_leader = 1"

# A sequential child as servers before 21.12 created it, holding the replica name alone. It has no
# ` (multiple leaders Ok)` suffix, so that leader does not support running without an election.
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$zk_root/old/leader_election/leader_election-0';
                              create '$zk_root/old/leader_election/leader_election-0000000001' 'r1'"

echo "-- CREATE reports the old leader"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_old_r2 (x UInt32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/old', 'r2') ORDER BY x
    SETTINGS replicated_can_become_leader = 1" 2>&1 | grep -o -m1 -F 'SUPPORT_IS_DISABLED'

echo "-- SYSTEM RESTART REPLICA returns, and the table is readonly"
$CLICKHOUSE_CLIENT -q "SYSTEM RESTART REPLICA t_old_r2"
$CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_old_r2'"

echo "-- ATTACH returns, and the table is readonly"
$CLICKHOUSE_CLIENT -q "DETACH TABLE t_old_r2 SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE t_old_r2"
$CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_old_r2'"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_old_r2 SYNC; DROP TABLE t_old SYNC"
