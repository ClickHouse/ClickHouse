#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: the test needs the delay of the server-global failpoint `rmt_delay_commit_part`, which a concurrent run would disable.
# no-replicated-database, no-shared-merge-tree: the test removes a `ReplicatedMergeTree` block number lock by its literal Keeper path.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

locks_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_attach_failed_commit/block_numbers/all"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT rmt_delay_commit_part" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_attach_failed_commit SYNC" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_attach_failed_commit SYNC;
    CREATE TABLE t_attach_failed_commit (a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_attach_failed_commit', 'r1') ORDER BY a
    SETTINGS replicated_deduplication_window = 0;
    INSERT INTO t_attach_failed_commit VALUES (1), (2), (3);
    SET alter_sync = 2;
    ALTER TABLE t_attach_failed_commit DETACH PARTITION tuple();
    SYSTEM STOP CLEANUP t_attach_failed_commit;
    SYSTEM ENABLE FAILPOINT rmt_delay_commit_part;
"

# The commit is delayed after the part is renamed into the table. Removing its block number lock meanwhile
# makes the commit fail with QUERY_WAS_CANCELLED.
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_attach_failed_commit ATTACH PARTITION tuple() SETTINGS insert_keeper_fault_injection_probability = 0" 2>&1 | grep -o -m1 'QUERY_WAS_CANCELLED' &

lock=""
for _ in {1..300}; do
    lock=$($CLICKHOUSE_KEEPER_CLIENT -q "ls '$locks_path'" 2>/dev/null | tr ' ' '\n' | grep -m1 '^block-')
    [[ -n "$lock" ]] && break
    sleep 0.1
done
[[ -n "$lock" ]] && $CLICKHOUSE_KEEPER_CLIENT -q "rm '$locks_path/$lock'"
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT rmt_delay_commit_part;
    SELECT 'parts pointing into detached', count() FROM system.parts
    WHERE database = currentDatabase() AND table = 't_attach_failed_commit' AND path LIKE '%/detached/attaching_%';
    SELECT 'detached parts', count() FROM system.detached_parts
    WHERE database = currentDatabase() AND table = 't_attach_failed_commit';
    ALTER TABLE t_attach_failed_commit ATTACH PARTITION tuple();
    SELECT 'attached rows', count(), sum(a) FROM t_attach_failed_commit;
    SELECT 'detached parts', count() FROM system.detached_parts
    WHERE database = currentDatabase() AND table = 't_attach_failed_commit';
"
