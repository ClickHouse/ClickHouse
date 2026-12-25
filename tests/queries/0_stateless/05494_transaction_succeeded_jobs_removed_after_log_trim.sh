#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-ordinary-database, no-replicated-database
# Tag zookeeper, no-fasttest: the job status records are znodes in Keeper.
# Tag no-ordinary-database, no-replicated-database: transactions need an Atomic database and MergeTree.
#
# A committed transaction's `succeeded_jobs` record is removed once its `/log` entry is trimmed; later
# commits let the cleanup trim it. Before, the replica holding the cleanup lease never removed it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

SUCCEEDED="/test/clickhouse/txn/succeeded_jobs"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_05494;
    CREATE TABLE t_05494 (n Int64) ENGINE = MergeTree ORDER BY n"

tx 1 "BEGIN TRANSACTION" > /dev/null
tx 1 "INSERT INTO t_05494 SETTINGS async_insert = 0 VALUES (1)" > /dev/null
read -r _ hash < <(tx 1 "SELECT tid_hash FROM system.transactions WHERE tid = transactionID()
    SETTINGS throw_on_unsupported_query_inside_transaction = 0")
# A running transaction keeps the `/log` entries after its snapshot, so commits of other tests cannot
# trim the entry of tx 1 before the first check.
tx 2 "BEGIN TRANSACTION" > /dev/null
tx 1 "COMMIT" > /dev/null

records() { $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$SUCCEEDED' AND name = '$hash'"; }
echo "record after commit: $(records)"
tx 2 "ROLLBACK" > /dev/null

for _ in $(seq 1 120); do
    [ "$(records)" = "0" ] && break
    $CLICKHOUSE_CLIENT -q "BEGIN TRANSACTION; INSERT INTO t_05494 SETTINGS async_insert = 0 VALUES (2); COMMIT"
    sleep 1
done
echo "record after the log trim: $(records)"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_05494"
