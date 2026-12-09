#!/usr/bin/env bash
# Tags: zookeeper, no-ordinary-database, no-replicated-database, no-parallel
# Tag zookeeper: the transaction-log state of a replica is a pair of znodes under
#   <transaction_log.zookeeper_path>/replicas.
# Tag no-ordinary-database: transactions need an Atomic database.
# Tag no-replicated-database: a Replicated database turns MergeTree into ReplicatedMergeTree, and
#   transactions do not support it.
# Tag no-parallel: that replica registry is system-global - this test adds children to it by hand and
#   removes them again, so a second copy would count a half-built registry, or remove them too early.

# Test: TransactionLog::computeGlobalMinTailPtr derives the floor for cluster log cleanup from the
# children of <transaction_log.zookeeper_path>/replicas and skips every child that is not the state
# of a live replica: one too short to hold a 36-character UUID prefix, one whose prefix is not a
# UUID, and both nodes of a replica whose `_session` holds the "DEAD" sentinel. Source of the
# expected behaviour: the comments of that function in src/Interpreters/TransactionLog.cpp - "dead
# replicas (data == DEAD) are excluded so a crashed node doesn't freeze GC; live replicas must each
# contribute a `_tail_ptr` below" - and the same skip-and-continue rule that parseSessionState in
# src/Interpreters/TransactionSession.cpp applies.
#
# So none of those children may be read as a live replica that still needs old log entries: cleanup
# has to keep advancing. That is the observable part. The `csn-*` znode of a committed transaction
# leaves /log once the floor has moved past it, and a pass that took one of the children for a live
# replica, or that threw on it, would answer "defer" every time and the znode would stay. Every
# injected `_tail_ptr` therefore carries an obsolete CSN: folding one of them into the floor pins the
# floor below every committed entry, so such a pass cannot remove the entry either.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

REPLICAS="/test/clickhouse/txn/replicas"
LOG_PATH="/test/clickhouse/txn/log"
# `runUpdatingThread` waits with a bounded `tryWait(1000)`, so it retries the cleanup pass about once
# per second. The poll below breaks on the first pass that removes the entry; its bound is only there
# to outlast the retries, and is generous because one pass on a sanitizer build can take seconds.
POLL_INTERVAL=0.2
POLL_TRIES=300
# Shorter than 37 characters, so no UUID prefix can be read out of either of them. The second one
# also ends with `_tail_ptr`, which carries it as far as the length check of the second loop.
SHORT_CHILD="x"
SHORT_TAIL_PTR="abc_tail_ptr"
# Exactly 36 characters in the shape of a UUID, but 'z' is not a hex digit, so the parse throws.
NOT_A_UUID="zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz"
# A valid UUID that no replica of this server can own - its own id is ServerUUID, a random one.
DEAD_REPLICA="00000000-0000-4000-8000-000000000001"
# An obsolete floor, at or below every CSN of this log: `Tx::deserializeCSN` reads it as 0, and
# `computeGlobalMinTailPtr` folds a live replica's `_tail_ptr` into the floor with `std::min`. So a
# pass that read any of these children as the state of a live replica would come back with a floor
# of 0, which is not above the current watermark, and the committed entry below would stay in the
# log. Skipping them is therefore the only way the assertion below can hold.
OBSOLETE_TAIL_PTR="csn-0000000000"
CHILDREN=("$SHORT_CHILD" "$SHORT_TAIL_PTR" "${NOT_A_UUID}_session" "${NOT_A_UUID}_tail_ptr"
          "${DEAD_REPLICA}_session" "${DEAD_REPLICA}_tail_ptr")
NAME_LIST=$(printf "'%s'," "${CHILDREN[@]}")
NAME_LIST="${NAME_LIST%,}"

# The registry is system-global, so the children are removed again on every path out of the test.
# system.zookeeper only writes, so that goes through Keeper, the way
# 05882_csn_log_entry_affected_row_lists.sh removes its log entry. Registered before the insert, so
# an interrupt in between is covered too.
cleanup() {
    local child
    for child in "${CHILDREN[@]}"; do
        $CLICKHOUSE_KEEPER_CLIENT -q "rm '$REPLICAS/$child'" > /dev/null 2>&1 || true
    done
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS txn_cleanup_floor"
$CLICKHOUSE_CLIENT -q "CREATE TABLE txn_cleanup_floor (n Int64) ENGINE = MergeTree ORDER BY n"

# Creates the log and the replica registry, and starts the thread that runs cleanup.
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC TRANSACTION LOG"

# The `_session` of the unparsable pair is not "DEAD": its prefix never parses, so that pair is
# dropped before the sentinel is looked at, while the pair below it is dropped because of it.
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (path, name, value) VALUES
    ('$REPLICAS', '$SHORT_CHILD', ''),
    ('$REPLICAS', '$SHORT_TAIL_PTR', '$OBSOLETE_TAIL_PTR'),
    ('$REPLICAS', '${NOT_A_UUID}_session', '$NOT_A_UUID'),
    ('$REPLICAS', '${NOT_A_UUID}_tail_ptr', '$OBSOLETE_TAIL_PTR'),
    ('$REPLICAS', '${DEAD_REPLICA}_session', 'DEAD'),
    ('$REPLICAS', '${DEAD_REPLICA}_tail_ptr', '$OBSOLETE_TAIL_PTR')"

$CLICKHOUSE_CLIENT -q "SELECT 'children_cleanup_has_to_skip', count() FROM system.zookeeper
    WHERE path = '$REPLICAS' AND name IN ($NAME_LIST)"

# Every INSERT pins async_insert = 0: an async insert inside a transaction is not implemented.
COMMIT_ONE="BEGIN TRANSACTION; INSERT INTO txn_cleanup_floor SETTINGS async_insert = 0 SELECT 1; COMMIT"
COMMIT_TWO="BEGIN TRANSACTION; INSERT INTO txn_cleanup_floor SETTINGS async_insert = 0 SELECT 2; COMMIT"

# The first commit appends the entry whose removal is the assertion. It cannot be removed yet - an
# entry that is still the newest one of the log stays - so the name read back here is stable.
$CLICKHOUSE_CLIENT -q "$COMMIT_ONE"
CSN=$($CLICKHOUSE_CLIENT -q "SELECT max(toUInt64OrZero(substring(name, 5))) FROM system.zookeeper
    WHERE path = '$LOG_PATH' AND name LIKE 'csn-%'")
NODE=$(printf 'csn-%010d' "$CSN")
$CLICKHOUSE_CLIENT -q "SELECT 'commit_entry_in_the_log', count() FROM system.zookeeper
    WHERE path = '$LOG_PATH' AND name = '$NODE'"

# The second commit lifts the newest CSN of the log above the first entry, which is what makes that
# entry removable, and wakes the thread that runs cleanup.
$CLICKHOUSE_CLIENT -q "$COMMIT_TWO"

for ((i = 0; i < POLL_TRIES; i++)); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper
        WHERE path = '$LOG_PATH' AND name = '$NODE'")" = "0" ] && break
    sleep "$POLL_INTERVAL"
done

# Cleanup advanced past the first entry, so it read a floor out of the registry instead of
# deferring; the server did not take itself for a dead replica over the children it skipped; and
# the rows of both transactions are readable.
$CLICKHOUSE_CLIENT -q "
SELECT 'commit_entry_left_in_the_log', count() FROM system.zookeeper
    WHERE path = '$LOG_PATH' AND name = '$NODE';
SELECT 'own_session_not_dead', count() FROM system.zookeeper
    WHERE path = '$REPLICAS' AND name = concat(toString(serverUUID()), '_session') AND value != 'DEAD';
SELECT 'rows_of_both_transactions', count() FROM txn_cleanup_floor;"
