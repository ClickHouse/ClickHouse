#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database
# no-fasttest: the read must be dispatched to a worker (tests/config/config.d/distributed_query.xml)

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CURDIR"/transactions.lib

DP="make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 0, max_rows_to_group_by = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_dp_txn;
    DROP TABLE IF EXISTS t_dp_txn_drop;
    CREATE TABLE t_dp_txn (n UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_dp_txn_drop (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS old_parts_lifetime = 3600;
    SYSTEM STOP MERGES t_dp_txn_drop;
    INSERT INTO t_dp_txn VALUES (1);
    INSERT INTO t_dp_txn_drop SELECT number FROM numbers(1000);"

# Outside a transaction the same query is distributed: strict mode does not throw.
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(n) FROM t_dp_txn SETTINGS $DP, distributed_plan_fallback_to_local_execution = 0"

# Dirty read: tx 2 inserts and never commits.
tx 2 "BEGIN TRANSACTION"
tx 2 "INSERT INTO t_dp_txn SETTINGS async_insert = 0 VALUES (100)"
tx 1 "BEGIN TRANSACTION"
tx 1 "SELECT count(), sum(n) FROM t_dp_txn SETTINGS $DP"
tx 2 "ROLLBACK"

# Non-repeatable read: tx 3 commits after the snapshot of tx 1.
tx 3 "BEGIN TRANSACTION"
tx 3 "INSERT INTO t_dp_txn SETTINGS async_insert = 0 VALUES (100)"
tx 3 "COMMIT"
tx 1 "SELECT count(), sum(n) FROM t_dp_txn SETTINGS $DP"
tx 1 "SELECT (SELECT (count(), sum(n)) FROM t_dp_txn) SETTINGS $DP"

# A bucketed read still sees the part tx 4 removed after the snapshot of tx 1.
tx 4 "BEGIN TRANSACTION"
tx 4 "ALTER TABLE t_dp_txn_drop DROP PARTITION ID 'all'"
tx 4 "COMMIT"
tx 1 "SELECT count(), sum(n) FROM t_dp_txn_drop SETTINGS $DP, distributed_plan_max_rows_to_broadcast = 0, distributed_plan_default_reader_bucket_count = 2"

# The read inside the transaction stays local: strict mode refuses it (this fails tx 1, so it goes last).
tx 1 "SELECT count(), sum(n) FROM t_dp_txn SETTINGS $DP, distributed_plan_fallback_to_local_execution = 0" | grep -o SUPPORT_IS_DISABLED | uniq
tx 1 "ROLLBACK"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_dp_txn; DROP TABLE t_dp_txn_drop"
