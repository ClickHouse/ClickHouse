#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# Tag zookeeper, no-fasttest: the job status records are znodes in Keeper.
# Tag no-parallel: the evictor is server-wide; parallel copies queue behind each other's records.
#
# `evictInvalidTids` removes at most 1024 records per call. A dead peer left 1200 records in
# `invalid_jobs` and `succeeded_jobs` from a session it has moved past: later calls remove them all.
# Its records from a later session stay. The peer's `_session` node says "DEAD", so dead-replica
# marking skips it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TXN_PATH="/test/clickhouse/txn"
INVALID_JOBS="$TXN_PATH/invalid_jobs"
SUCCEEDED_JOBS="$TXN_PATH/succeeded_jobs"
PEER=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
SESSION_NODE="$TXN_PATH/replicas/${PEER}_session"
# Record names are TID hashes; any numbers not used by real records will do.
BASE=$((RANDOM * 100000 + 1000000000))
OLD_INVALID=700
OLD_SUCCEEDED=500
NEW_INVALID="$INVALID_JOBS/$((BASE + 2000))"
NEW_SUCCEEDED="$SUCCEEDED_JOBS/$((BASE + 2001))"

kc() { $CLICKHOUSE_KEEPER_CLIENT -q "$1" </dev/null; }
cleanup() { for p in "$NEW_INVALID" "$NEW_SUCCEEDED" "$SESSION_NODE"; do kc "rm '$p'" 2>/dev/null; done; }
trap cleanup EXIT

# Starting a transaction creates the transaction log's Keeper nodes, if this is the first one.
$CLICKHOUSE_CLIENT -q "BEGIN TRANSACTION; ROLLBACK"

# The peer's session is at version 2: created, then changed twice.
kc "create '$SESSION_NODE' 'DEAD'"
kc "set '$SESSION_NODE' 'DEAD'"
kc "set '$SESSION_NODE' 'DEAD'"

# Records hold `<format> (start_csn, local_tid, host_id, session)`. Old ones are from session 1.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value)
    SELECT '$INVALID_JOBS', toString($BASE + number), concat('1 (1, ', toString(number + 1), ', $PEER, 1)')
    FROM numbers($OLD_INVALID)"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value)
    SELECT '$SUCCEEDED_JOBS', toString($BASE + 1000 + number), concat('1 (1, ', toString(number + 1001), ', $PEER, 1)')
    FROM numbers($OLD_SUCCEEDED)"
kc "create '$NEW_INVALID' '1 (1, 3000, $PEER, 5)'"
kc "create '$NEW_SUCCEEDED' '1 (1, 3001, $PEER, 5)'"

old_left() {
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.zookeeper
        WHERE path IN ('$INVALID_JOBS', '$SUCCEEDED_JOBS') AND toUInt64OrZero(name) BETWEEN $BASE AND $BASE + 1999"
}

for _ in $(seq 1 120); do
    [ "$(old_left)" = "0" ] && break
    sleep 0.5
done
echo "old records after: $(old_left)"
echo "later-session invalid_jobs record: $(kc "exists '$NEW_INVALID'")"
echo "later-session succeeded_jobs record: $(kc "exists '$NEW_SUCCEEDED'")"
