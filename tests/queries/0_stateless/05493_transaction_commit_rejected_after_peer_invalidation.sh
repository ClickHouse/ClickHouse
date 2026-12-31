#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-ordinary-database, no-replicated-database, no-random-detach
# Tag zookeeper, no-fasttest: the job status records are znodes in Keeper.
# Tag no-ordinary-database, no-replicated-database: transactions need an Atomic database and MergeTree.
# no-random-detach: reattaching tables inside an open transaction hangs
#
# A peer's takeover writes `invalid_jobs/<T>` while T is running: COMMIT must fail and write no
# `succeeded_jobs/<T>`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

INVALID="/test/clickhouse/txn/invalid_jobs"
SUCCEEDED="/test/clickhouse/txn/succeeded_jobs"
NO_THROW="SETTINGS throw_on_unsupported_query_inside_transaction = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_05493;
    CREATE TABLE t_05493 (n Int64) ENGINE = MergeTree ORDER BY n"

tx 1 "BEGIN TRANSACTION" > /dev/null
tx 1 "INSERT INTO t_05493 SETTINGS async_insert = 0 VALUES (1)" > /dev/null
# The record name is the TID hash; the value is `1 (start_csn, local_tid, host_id, session)`.
read -r _ hash record < <(tx 1 "
    SELECT tid_hash, concat('1 (', toString(tid.1), ', ', toString(tid.2), ', ', toString(tid.3), ', ', toString(tid.4), ')')
    FROM system.transactions WHERE tid = transactionID() $NO_THROW")
trap '$CLICKHOUSE_KEEPER_CLIENT -q "rm \"$INVALID/$hash\"" </dev/null; tx_rollback_all' EXIT

$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (path, name, value) VALUES ('$INVALID', '$hash', '$record')"

echo "commit: $(tx 1 "COMMIT" | grep -o -m1 'SERIALIZATION_ERROR' || echo OK)"
echo "succeeded record: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$SUCCEEDED' AND name = '$hash'")"
echo "rows: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM t_05493")"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_05493"
