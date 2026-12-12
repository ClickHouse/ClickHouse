#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-random-detach
# zookeeper: the test edits the `leader_election` node of a replicated table in Keeper by hand.
# no-shared-merge-tree: `leader_election` is a `ReplicatedMergeTree` node that the substituted
#   engine never creates, so none of the three states below can be set up.
# no-replicated-database: the nodes are addressed by the table's literal ZooKeeper path, which a
#   `Replicated` database rewrites.
# no-random-detach: a reattached table runs the old-leader check in its attach thread, where the
#   `Poco::Exception` it throws is not caught (https://github.com/ClickHouse/ClickHouse/issues/140366).

# `zkutil::checkNoOldLeaders` (src/Storages/MergeTree/LeaderElection.h) runs once per replica, from
# `StorageReplicatedMergeTree::startBeingLeader`. Replication is "asynchronous and multi-master"
# (docs/reference/engines/table-engines/mergetree-family/replication.mdx), so there is no leader to
# elect any more: the function only has to prove that no replica older than 20.6 still holds the
# election under `<zookeeper_path>/leader_election`, and then makes the multi-leader mode permanent
# by replacing the children of that node with the marker `leader_election-0`.
#
# Three states of that node are untested. Each of them is set up here by creating one healthy
# replica, editing Keeper, and then adding a second replica at the same path: the outcome of the
# check is user visible on a fresh CREATE, while on ATTACH the startup runs in the attach thread,
# which leaves the table in readonly mode instead of reporting anything.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

zk_root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

# Reads a client output and prints the name of its error code, or `OK` when the query succeeded.
code_name() {
    local code
    code=$(sed -n 's/^Code: \([0-9]\{1,\}\)\..*/\1/p' | head -1)
    $CLICKHOUSE_CLIENT -q "SELECT errorCodeToName(${code:-0})"
}

# The first replica of a path: it creates the whole structure in Keeper, `leader_election` included.
# The path is spelled out instead of using `$zk_root`, so that the style check sees the prefix.
first_replica() {
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$2', 'r1') ORDER BY x
        SETTINGS replicated_can_become_leader = 1"
}

# A second replica of the same path, started after the hand-edit. Prints the error code name.
second_replica() {
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $1 (x UInt32)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$2', 'r2') ORDER BY x
        SETTINGS replicated_can_become_leader = 1" 2>&1 | code_name
}

# Both replicas of every path, the second one first. A table whose startup threw is registered all
# the same (`doCreateTable` registers it before it calls `startup`), so each of the six names needs
# its drop. `SYNC` makes the replica, and with the last replica of a path the path itself, leave
# Keeper before the next statement runs.
drop_all() {
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_none_r2 SYNC; DROP TABLE IF EXISTS t_none SYNC;
        DROP TABLE IF EXISTS t_old_r2 SYNC; DROP TABLE IF EXISTS t_old SYNC;
        DROP TABLE IF EXISTS t_badver_r2 SYNC; DROP TABLE IF EXISTS t_badver SYNC"
}

# So that a repeated run against the same database starts from the state the first one started from.
drop_all

echo "-- no leader_election node at all: there is nothing to check, the replica starts"
first_replica t_none none
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$zk_root/none/leader_election/leader_election-0';
                              rm '$zk_root/none/leader_election'"
second_replica t_none_r2 none
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_none_r2"
# The node stays away: the function returns before it would recreate anything under it.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$zk_root/none' AND name = 'leader_election'"

echo "-- a leader of a version before 20.6 holds the election: the replica refuses to start"
first_replica t_old old
# A sequential child as servers before 21.12 created it, holding the replica name alone. It has no
# ` (multiple leaders Ok)` suffix, so that leader does not support running without an election.
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$zk_root/old/leader_election/leader_election-0';
                              create '$zk_root/old/leader_election/leader_election-0000000001' 'r1'"
second_replica t_old_r2 old

echo "-- the transaction fails with a code the function does not retry on: it is reported"
first_replica t_badver badver
# With no children left, the function replaces the node itself: `remove(path, 0)` + `create(path)` +
# the marker. The write below only raises the version of `leader_election` from 0 to 1 (its data is
# never read), which makes that remove fail with ZBADVERSION - not one of the three codes that the
# function treats as "a leader appeared in the meantime" and retries on.
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$zk_root/badver/leader_election/leader_election-0';
                              set '$zk_root/badver/leader_election' 'bumped'"
second_replica t_badver_r2 badver
# The failed transaction changed nothing: the marker was not created either.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$zk_root/badver/leader_election'"

# Put the node of the first case back, now that its absence has been asserted: dropping the last
# replica of a path removes the fixed children of `<zookeeper_path>` in one transaction, and a
# missing `leader_election` makes that transaction fail with ZNONODE. The drop then still succeeds,
# recursively, but it logs two warnings, and with an `Ordinary` database it runs in the query thread,
# where `send_logs_level = warning` sends them to the client's stderr and fails the test.
# The data of the node is a container that nobody reads; it gets one byte because `create` of the
# Keeper client needs a non-empty value (`parseKeeperArg`), and the drop removes the node right away.
$CLICKHOUSE_KEEPER_CLIENT -q "create '$zk_root/none/leader_election' 'x'"

# The database and the Keeper paths are left as they were found.
drop_all
