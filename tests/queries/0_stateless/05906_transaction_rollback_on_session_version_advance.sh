#!/usr/bin/env bash
# Tags: zookeeper, no-parallel
# Tag zookeeper: a replica's session identity is the Keeper version of the znode
#   `<uuid>_session` under <transaction_log.zookeeper_path>/replicas, which this test bumps by hand.
# Tag no-parallel: both levers are system-global - SYSTEM RECONNECT ZOOKEEPER drops the one Keeper
#   session of the server, and the reconnect rolls back every running transaction of the server.

# Test: TransactionManager::advanceSessionVersionAndRollbackStaleTxns rolls back every running
# transaction whose TID still carries a session version older than the one the replica claims after
# it lost its Keeper session. Source of the expected behaviour: the class comment of
# TransactionSession in src/Interpreters/TransactionSession.h - "A TID dies either because its
# replica's session identity moved on - the Keeper version of `<uuid>_session`, embedded in every
# TID that replica mints, bumped by a restart or by a peer's `markDeadReplicas`". A transaction that
# died this way accepts only ROLLBACK afterwards.
#
# A peer replica declares this one dead by bumping that znode. One server is enough to reproduce it:
# writing the znode's own value back through system.zookeeper increments its Keeper version, which
# is what renewSession compares after the reconnect. The reconnect is what makes the updating thread
# see the lost session, so the order is bump first, reconnect second.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

REPLICAS="/test/clickhouse/txn/replicas"
POLL_INTERVAL=0.1
POLL_TRIES=30

# The transaction is minted with the current session version, so it goes stale as soon as that
# version moves. Its host_id names the znode that carries the version.
tx 1 "BEGIN TRANSACTION" > /dev/null
SESSION_NODE="$(tx 1 "SELECT transactionID().3" | awk '{print $2}')_session"

tx 1 "SELECT 'running_before_reconnect', count() FROM numbers(3)"

# Rewrite the znode with the value it already holds: the content stays ours, the version advances.
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value)
    SELECT '$SESSION_NODE', '$REPLICAS', value
    FROM system.zookeeper WHERE path = '$REPLICAS' AND name = '$SESSION_NODE'"
$CLICKHOUSE_CLIENT -q "SYSTEM RECONNECT ZOOKEEPER"

# The rollback runs in the background updating thread, so this is a bounded poll.
for ((i = 0; i < POLL_TRIES; i++)); do
    code=$(tx 1 "SELECT count() FROM numbers(3)" | grep -o -m1 'INVALID_TRANSACTION')
    [ -n "$code" ] && break
    sleep "$POLL_INTERVAL"
done
echo -e "rolled_back_after_reconnect\t${code:-none}"

# Only ROLLBACK is accepted; after it the session serves queries again.
tx 1 "ROLLBACK"
tx 1 "SELECT 'usable_after_rollback', count() FROM numbers(3)"
