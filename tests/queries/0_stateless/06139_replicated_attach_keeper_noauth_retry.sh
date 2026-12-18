#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-ordinary-database, no-parallel
# Tag zookeeper: the subject is ReplicatedMergeTree initialization against Keeper.
# Tag no-shared-merge-tree: SharedMergeTree has no ReplicatedMergeTreeAttachThread, so the
#   initialization retry under test does not exist with the engine substituted.
# Tag no-replicated-database: the replica is created with an explicit UUID, which a Replicated
#   database rejects.
# Tag no-ordinary-database: the same explicit UUID is rejected with INCORRECT_QUERY by
#   InterpreterCreateQuery::assertOrSetUUID unless the database engine is Atomic.
# Tag no-parallel: the ZNOAUTH below is a hardware error, which ends the server's own Keeper session
#   (ZooKeeper::receiveEvent), and every test running at the same time uses that session.

# A Keeper error that `Coordination::isHardwareError` reports as a hardware error (ZNOAUTH is in that
# list, src/Common/ZooKeeper/IKeeper.cpp) must not end the initialization of a replica:
# ReplicatedMergeTreeAttachThread::run() keeps the replica read-only and re-schedules initialization
# after `initialization_retry_period`, instead of giving the table up as permanently broken
# (src/Storages/MergeTree/ReplicatedMergeTreeAttachThread.cpp, and
# docs/en/engines/table-engines/mergetree-family/replication.md on the read-only replica state).
# The table metadata node here is created by another Keeper identity, so the node grants access only
# to that identity and the server's own session is answered with ZNOAUTH when it reads the node.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The server logs say nothing about the state under test.
CLIENT="${CLICKHOUSE_CLIENT} --server_logs_file=/dev/null"

# The path is top level on purpose: with an authenticated Keeper connection every node under
# /clickhouse belongs to the server's own identity, and a node of another identity can only be
# created below a parent that the other identity is allowed to write to.
ZK_ROOT="/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_other_identity"
KEEPER_OTHER="$CLICKHOUSE_BINARY keeper-client --port $CLICKHOUSE_PORT_KEEPER --connection-timeout 60 --session-timeout 60 --operation-timeout 60 --identity other_user:other_secret"

TABLE_UUID=$($CLIENT -q "SELECT generateUUIDv4()")
# The path is spelled out again here because the style check wants to read the test's Keeper prefix
# inside the engine arguments.
$CLIENT -q "CREATE TABLE t_attach_noauth UUID '$TABLE_UUID' (k UInt64)
            ENGINE = ReplicatedMergeTree('/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}_other_identity', 'r1')
            ORDER BY k SETTINGS initialization_retry_period = 1"
# The nodes of the server's own identity are dropped while the table is detached.
$CLIENT -q "DETACH TABLE t_attach_noauth"
$CLIENT -q "SYSTEM DROP REPLICA 'r1' FROM ZKPATH '$ZK_ROOT'"

# Every node below grants access only to the other identity, so the server's session is answered
# with ZNOAUTH by the first probe of one of them, an exists or a read.
$KEEPER_OTHER -q "touch '$ZK_ROOT'"
$KEEPER_OTHER -q "create '$ZK_ROOT/metadata' 'readable by another identity only'"
$KEEPER_OTHER -q "touch '$ZK_ROOT/replicas'"
$KEEPER_OTHER -q "touch '$ZK_ROOT/replicas/r1'"
$KEEPER_OTHER -q "create '$ZK_ROOT/replicas/r1/host' 'readable by another identity only'"
$KEEPER_OTHER -q "create '$ZK_ROOT/replicas/r1/metadata' 'readable by another identity only'"

$CLIENT -q "ATTACH TABLE t_attach_noauth" 2>/dev/null

# The ATTACH itself is answered: the replica exists and is read-only, because its initialization
# could not finish. Scoped to this database, so no other test's table can supply the answer.
$CLIENT -q "SELECT count(), max(is_readonly) FROM system.replicas
            WHERE database = currentDatabase() AND table = 't_attach_noauth'"

# `StorageReplicatedMergeTree::startup` waits for the first initialization attempt to finish before
# the ATTACH is answered, so the attempt above has already ended in one of the two ways. A write
# tells them apart: the retryable path leaves the initialization unfinished and the write is refused
# with NOT_INITIALIZED, where the non-retryable path declares the initialization done and the very
# same write is refused with TABLE_IS_READ_ONLY instead.
$CLIENT -q "INSERT INTO t_attach_noauth VALUES (1)" 2>&1 | grep -o -m1 -F 'NOT_INITIALIZED'

# Reading it is still answered, with no rows.
$CLIENT -q "SELECT count() FROM t_attach_noauth"

# The failed attempt did not silently finish the initialization: the replica is still read-only.
$CLIENT -q "SELECT max(is_readonly) FROM system.replicas
            WHERE database = currentDatabase() AND table = 't_attach_noauth'"

# The retry itself has to be observable, not only the state it leaves behind. Remove the table
# metadata node from Keeper: a later attempt then no longer reads the node of the other identity, it
# finds no metadata at all, keeps the replica read-only and declares the initialization finished
# (`has_metadata_in_zookeeper = false` in ReplicatedMergeTreeAttachThread::runImpl). From that moment
# the very same write is refused with TABLE_IS_READ_ONLY instead of NOT_INITIALIZED, and nothing but
# another attempt can change the answer: an initialization that gives up after its first retryable
# failure keeps answering NOT_INITIALIZED for as long as the table exists.
$KEEPER_OTHER -q "rm '$ZK_ROOT/metadata'"

# The probe is bounded by elapsed time, not by a number of turns: a count of client invocations says
# nothing about how much time has passed, so a fast machine could finish the turns before the retry
# that the failed attempt scheduled 1 s ahead has run. `SECONDS` is bash's own wall clock and the
# deadline is thirty times the retry period, so the loop gives up only long after the retry had its
# time. Each turn is one client invocation and so has no delay of its own, and the loop stops at the
# first answer that only a later attempt can give. A missing retry prints the last answer and fails
# the reference instead of hanging.
CODE=
DEADLINE=$((SECONDS + 30))
while [ "$SECONDS" -lt "$DEADLINE" ]; do
    CODE=$($CLIENT -q "INSERT INTO t_attach_noauth VALUES (2)" 2>&1 | grep -o -m1 -E 'NOT_INITIALIZED|TABLE_IS_READ_ONLY')
    [ "$CODE" = 'TABLE_IS_READ_ONLY' ] && break
done
echo "$CODE"

$KEEPER_OTHER -q "rmr '$ZK_ROOT'"
$CLIENT -q "DROP TABLE t_attach_noauth SYNC"
