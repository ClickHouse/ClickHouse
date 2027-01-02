#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-random-detach: the queries of the open transactions run in other sessions while their tables are reattached
# A read in a transaction asks Keeper nothing about a writer with no CSN at or below its snapshot: a MergeTree
# transaction rolling back, and a UNIQUE KEY INSERT committed in Keeper and not loaded here.
# Red if a `keeper` line is above 0. no-fasttest: RocksDB. no-parallel: server-wide fail points.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./transactions.lib
. "$CUR_DIR"/transactions.lib

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

FP_ROLLBACK=transaction_rollback_pause_after_mark
FP_INSERT=unique_key_insert_pause_before_commit
FP_LOSE_REPLY=transaction_force_unknown_state_after_commit
FP_AFTER_COMMIT=transaction_after_commit_pause

# An early exit leaves statements running and transactions open. `$FP_INSERT` goes last: an INSERT released while
# `$FP_LOSE_REPLY` is on loses its reply.
cleanup() {
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_ROLLBACK; SYSTEM DISABLE FAILPOINT $FP_LOSE_REPLY;
        SYSTEM DISABLE FAILPOINT $FP_AFTER_COMMIT; SYSTEM DISABLE FAILPOINT $FP_INSERT" > /dev/null 2>&1
    wait
    for i in 1 2; do tx "$i" "ROLLBACK" > /dev/null 2>&1; done
}
trap cleanup EXIT

# Returns once a thread is paused on fail point `$1`. The statement itself waits without a limit.
function wait_pause()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || { echo "nothing paused on $1"; exit 1; }
}

# Prints the newest entry of the transaction log in Keeper.
function last_log_entry()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" \
        -d "SELECT max(name) FROM system.zookeeper WHERE path = '/test/clickhouse/txn/log' AND name LIKE 'csn-%'"
}

# One row per partition, so a transaction can remove a row by dropping its partition.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_snapshot_csn (x UInt64) ENGINE = MergeTree PARTITION BY x ORDER BY x;
    CREATE TABLE uk_snapshot_csn (id UInt64, v String) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id);
    SYSTEM STOP MERGES uk_snapshot_csn;
    INSERT INTO t_snapshot_csn SETTINGS async_insert = 0 VALUES (0);
    INSERT INTO uk_snapshot_csn SETTINGS async_insert = 0 VALUES (1, 'a')"

# MergeTree: a transaction that wrote row 1 and removed row 0 is rolling back, and neither part is restored yet.
# The commit after its start puts the snapshot of the read above that start.
tx 1 "BEGIN TRANSACTION"
tx 1 "INSERT INTO t_snapshot_csn SETTINGS async_insert = 0 VALUES (1)"
tx 1 "ALTER TABLE t_snapshot_csn DROP PARTITION 0"
$CLICKHOUSE_CLIENT --wait_changes_become_visible_after_commit_mode wait_visible -q "BEGIN TRANSACTION;
    INSERT INTO t_snapshot_csn SETTINGS async_insert = 0 VALUES (2); COMMIT"
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP_ROLLBACK"
tx_async 1 "ROLLBACK"
# A read of a UNIQUE KEY table, such as the metrics thread's, rolls back too and stops there: wait for this one.
for i in {1..600}; do
    rolling_back=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.transactions WHERE state = 'ROLLED_BACK' AND NOT is_readonly")
    [[ $rolling_back -eq 1 ]] && break
    [[ $i -eq 600 ]] && { echo "nothing rolling back"; exit 1; }
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "BEGIN TRANSACTION;
    SELECT 'rolling back', groupArray(x) FROM (SELECT x FROM t_snapshot_csn ORDER BY x)
    SETTINGS log_comment = 'snapshot_csn rolling back';
    COMMIT"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_ROLLBACK"
tx_wait 1

# UNIQUE KEY: an INSERT replacing row 1 stops before its commit. No fail point rolls it back once it has registered
# its kill of row 1, so it commits in Keeper and loses the reply while this server has not loaded the log:
# another transaction loses its reply first, and the thread that loads the log stops in its finalization. That commit
# also puts the snapshot of the read above the start of the INSERT.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP_INSERT"
$CLICKHOUSE_CLIENT --async_insert 0 --max_execution_time 90 -q "INSERT INTO uk_snapshot_csn VALUES (1, 'b')" &
wait_pause $FP_INSERT
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP_LOSE_REPLY; SYSTEM ENABLE FAILPOINT $FP_AFTER_COMMIT"
$CLICKHOUSE_CLIENT --async_insert 0 --max_execution_time 90 -q "BEGIN TRANSACTION; INSERT INTO t_snapshot_csn VALUES (3); COMMIT" &
wait_pause $FP_AFTER_COMMIT

# The poll is tight and the reader's transaction begins before it, so the read follows the commit closely.
tx 2 "BEGIN TRANSACTION"
entry_before=$(last_log_entry)
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_INSERT"
committed=0
for _ in {1..3000}; do
    entry=$(last_log_entry)
    [[ $entry_before == csn-* && $entry == csn-* && $entry != "$entry_before" ]] && committed=1 && break
    sleep 0.01
done
echo "committed in Keeper $committed"
tx 2 "SELECT 'not loaded', groupArray((id, v)) FROM (SELECT id, v FROM uk_snapshot_csn ORDER BY id, v)
    SETTINGS log_comment = 'snapshot_csn not loaded'"
tx 2 "ROLLBACK"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP_AFTER_COMMIT; SYSTEM DISABLE FAILPOINT $FP_LOSE_REPLY"
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'keeper', replaceOne(log_comment, 'snapshot_csn ', ''), ProfileEvents['ZooKeeperTransactions']
    FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
        AND current_database = currentDatabase() AND log_comment LIKE 'snapshot_csn %'
    ORDER BY event_time_microseconds;
    DROP TABLE t_snapshot_csn;
    DROP TABLE uk_snapshot_csn"
