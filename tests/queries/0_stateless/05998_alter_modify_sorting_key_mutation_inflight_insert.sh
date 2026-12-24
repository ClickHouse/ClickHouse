#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: a fail point that delays the commit of every insert into a replicated table
# no-replicated-database: the queries of a Replicated database are executed one by one
# no-shared-merge-tree: the test is about the mutations of ReplicatedMergeTree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation cannot change a column of a previous sorting key while some data parts still have that key.
# An insert that has got its block number before ALTER TABLE ... MODIFY ORDER BY writes a part with the previous
# sorting key, and it can commit the part after a mutation is assigned. The mutation covers such a part, because
# its block number is greater, but the part is not visible when the mutation is checked. So a mutation of a column
# of a previous sorting key is refused while such inserts are in progress.

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rmt_delay_commit_part"' EXIT

function wait_for()
{
    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.1
    done
    echo "timed out waiting for: $1"
}

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_inflight_r1 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_inflight_r2 SYNC"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_inflight_r1 (a UInt64, x UInt64, d UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_inflight', 'r1') ORDER BY x
    SETTINGS merge_parts_with_previous_sorting_key = 0"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_inflight_r2 (a UInt64, x UInt64, d UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_inflight', 'r2') ORDER BY x
    SETTINGS merge_parts_with_previous_sorting_key = 0"

# The insert gets its block number and waits before it commits the part, which is sorted by `x`.
# Without injected faults of Keeper: an insert that is retried gets another block number, after the mutations below.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT rmt_delay_commit_part"
$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "INSERT INTO t_modify_key_inflight_r2 VALUES (1, 20, 0), (2, 10, 0)" &
wait_for "
    SELECT count() FROM system.zookeeper
    WHERE path = (SELECT zookeeper_path || '/block_numbers/all' FROM system.replicas WHERE database = currentDatabase() AND table = 't_modify_key_inflight_r1')
        AND startsWith(name, 'block-')" 1
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rmt_delay_commit_part"

$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 -q "ALTER TABLE t_modify_key_inflight_r1 MODIFY ORDER BY a SETTINGS alter_sync = 1"

# Usually the insert is still in progress, and the mutation is refused because of that. If the insert has already
# committed the part, the mutation is refused because the replica has to get the part, or because it has got it.
update_result=$($CLICKHOUSE_CLIENT -q "ALTER TABLE t_modify_key_inflight_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 0" 2>&1)
if [[ "$update_result" == *CANNOT_ASSIGN_ALTER* ]] || [[ "$update_result" == *CANNOT_UPDATE_COLUMN* ]]; then
    echo "the mutation of the column of the previous sorting key is refused"
else
    echo "unexpected: $update_result"
fi

# A mutation of another column is assigned.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_modify_key_inflight_r1 UPDATE d = d + 1 WHERE 1 SETTINGS mutations_sync = 0"

wait

$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA t_modify_key_inflight_r1"
# Mutations are done in their order, so this one waits for the previous one on both replicas.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_modify_key_inflight_r1 UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2"

$CLICKHOUSE_CLIENT -q "SELECT a, x, d FROM t_modify_key_inflight_r1 ORDER BY a"
$CLICKHOUSE_CLIENT -q "SELECT a, x, d FROM t_modify_key_inflight_r2 ORDER BY a"
$CLICKHOUSE_CLIENT -q "
    SELECT table, count(), countIf(NOT is_done) FROM system.mutations
    WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_inflight\\_r%' GROUP BY table ORDER BY table"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_inflight_r1 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_inflight_r2 SYNC"
