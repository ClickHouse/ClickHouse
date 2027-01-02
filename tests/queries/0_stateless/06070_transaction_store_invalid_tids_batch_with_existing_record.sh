#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# no-fasttest: transactions need Keeper.
# no-parallel: the fail points are server-wide.
# no-random-detach: the concurrent sessions reattach the table `t` that the others insert into in open transactions,
# so their inserts fail with `UNKNOWN_TABLE`.
#
# Every rollback queues an `invalid_jobs` record (`smt_force_txn_rollback_invalidation`), and
# `transaction_skip_store_pending_invalid_tids` holds them back. One record already exists, as after
# a lock takeover. The others must still be written in a few `multi`s, not one each.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP_SKIP_STORE=transaction_skip_store_pending_invalid_tids
FP_INVALIDATE=smt_force_txn_rollback_invalidation
INVALID_JOBS=/test/clickhouse/txn/invalid_jobs
# More than `zkutil::MULTI_BATCH_SIZE` (100).
N=120

tx_query() {
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_06070_$1&session_timeout=180" --data-binary "$2"
}

# Run `$1 i` for i = 1..N, 16 at a time: one by one is too slow under sanitizers.
run_parallel() {
    for i in $(seq 1 $N); do
        "$1" "$i" &
        (( i % 16 == 0 )) && wait
    done
    wait
}

TID_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06070_tids"
mkdir -p "$TID_DIR"

open_tx() {
    tx_query "$1" "BEGIN TRANSACTION"
    tx_query "$1" "INSERT INTO t SETTINGS async_insert = 0 VALUES ($1)"
    tx_query "$1" "SELECT transactionID()" > "$TID_DIR/$1"
}

rollback_tx() {
    tx_query "$1" "ROLLBACK"
}

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t;
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_INVALIDATE; SYSTEM DISABLE FAILPOINT $FP_SKIP_STORE"; rm -rf "$TID_DIR"' EXIT
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP_SKIP_STORE"

# N open transactions, each in its own session.
run_parallel open_tx
tids=()
for i in $(seq 1 $N); do
    tids+=("$(cat "$TID_DIR/$i")")
done
tid_list=$(IFS=,; echo "${tids[*]}")

# The record name of a main job is the TID hash.
hashes=$($CLICKHOUSE_CLIENT -q "SELECT arrayStringConcat(groupArray(toString(tid_hash)), ',') FROM system.transactions WHERE tid IN ($tid_list)")
echo "transactions $($CLICKHOUSE_CLIENT -q "SELECT length(splitByChar(',', '$hashes'))")"

# The record of the first transaction exists already, as written by a takeover.
first_hash=$($CLICKHOUSE_CLIENT -q "SELECT tid_hash FROM system.transactions WHERE tid = ${tids[0]}")
first_tid_text=$($CLICKHOUSE_CLIENT -q "SELECT format('({}, {}, {}, {})', t.1, t.2, toString(t.3), t.4) FROM (SELECT ${tids[0]} AS t)")
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (path, name, value) SETTINGS async_insert = 0 VALUES ('$INVALID_JOBS', '$first_hash', '1 $first_tid_text lock taken over by test')"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP_INVALIDATE"
run_parallel rollback_tx
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_INVALIDATE"

start_time=$($CLICKHOUSE_CLIENT -q "SELECT now64(6)")
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_SKIP_STORE"

# Wait until every record exists.
for _ in $(seq 1 300); do
    stored=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$INVALID_JOBS' AND name IN splitByChar(',', '$hashes')")
    [ "$stored" -eq "$N" ] && break
    sleep 0.2
done
echo "stored $stored"

# Before, the existing record failed the batch, and each record then took its own `multi`.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS zookeeper_log"
multis=$($CLICKHOUSE_CLIENT -q "
    SELECT count(DISTINCT xid) FROM system.zookeeper_log
    WHERE event_time >= '$start_time' AND type = 'Request' AND op_num IN ('Create', 'CreateIfNotExists')
        AND path IN arrayMap(h -> concat('$INVALID_JOBS/', h), splitByChar(',', '$hashes'))")
echo "batched $([ "$multis" -le 10 ] && echo 1 || echo "0 ($multis multis)")"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
