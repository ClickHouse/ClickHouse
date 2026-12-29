#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# Tag zookeeper, no-fasttest: the job status records are znodes in Keeper.
#
# A replica that restarted or died does not remove its `succeeded_jobs` and `invalid_jobs` records
# itself. Once its `_session` version moved past the session in a record's TID, the cleanup owner
# removes the record, in both directories. A record from a later session stays.
# The replica is a fake peer: its `_session` node says "DEAD", so dead-replica marking skips it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TXN_PATH="/test/clickhouse/txn"
PEER=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
SESSION_NODE="$TXN_PATH/replicas/${PEER}_session"
# Record names are TID hashes; any number not used by a real record will do.
BASE=$((RANDOM * 100000 + 1000000000))
OLD_SUCCEEDED="$TXN_PATH/succeeded_jobs/$BASE"
OLD_INVALID="$TXN_PATH/invalid_jobs/$((BASE + 1))"
NEW_SUCCEEDED="$TXN_PATH/succeeded_jobs/$((BASE + 2))"

kc() { $CLICKHOUSE_KEEPER_CLIENT -q "$1" </dev/null; }
# An error shows up in the output, not as `0`.
exists() { kc "exists '$1'"; }
cleanup() { for p in "$OLD_SUCCEEDED" "$OLD_INVALID" "$NEW_SUCCEEDED" "$SESSION_NODE"; do kc "rm '$p'" 2>/dev/null; done; }
trap cleanup EXIT

# Starting a transaction creates the transaction log's Keeper nodes, if this is the first one.
$CLICKHOUSE_CLIENT -q "BEGIN TRANSACTION; ROLLBACK"

# The peer's session is at version 2: created, then changed twice.
kc "create '$SESSION_NODE' 'DEAD'"
kc "set '$SESSION_NODE' 'DEAD'"
kc "set '$SESSION_NODE' 'DEAD'"

# Records hold `<format> (start_csn, local_tid, host_id, session)`.
kc "create '$OLD_SUCCEEDED' '1 (1, 1, $PEER, 1)'"
kc "create '$OLD_INVALID' '1 (1, 2, $PEER, 1)'"
kc "create '$NEW_SUCCEEDED' '1 (1, 3, $PEER, 5)'"

for _ in $(seq 1 120); do
    [ "$(exists "$OLD_SUCCEEDED")$(exists "$OLD_INVALID")" = "00" ] && break
    sleep 0.5
done
echo "old succeeded_jobs record: $(exists "$OLD_SUCCEEDED")"
echo "old invalid_jobs record: $(exists "$OLD_INVALID")"
echo "later-session record: $(exists "$NEW_SUCCEEDED")"
