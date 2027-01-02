#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-shared-merge-tree
# no-fasttest, no-parallel: the test enables a fail point, which is server-global state.
# no-shared-merge-tree: the test is about another table engine.

# An `INSERT` that has committed its part to Keeper, and that has not made the part visible yet, when the partition is detached:
# the replica processes the removal of the range while the part is not in its working set, so the query copies the part
# to the `detached` directory itself instead of only removing it. The inserted row must not be lost.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If a query fails, the client stops before it disables the fail point: disable it on exit.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_pause_after_commit"' EXIT

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS detach_inflight SYNC;
    CREATE TABLE detach_inflight (k UInt64)
    ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/detach_inflight', 'r1') ORDER BY k;
    SYSTEM STOP MERGES detach_inflight;
    SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_insert_pause_after_commit;
"

$CLICKHOUSE_CLIENT -q "INSERT INTO detach_inflight SETTINGS async_insert = 0 VALUES (42)" &
insert_pid=$!

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    SYSTEM WAIT FAILPOINT simple_replicated_merge_tree_insert_pause_after_commit PAUSE;
    ALTER TABLE detach_inflight DETACH PARTITION tuple() SETTINGS alter_sync = 1;
    SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_pause_after_commit;
"

wait $insert_pid
echo "insert exit code $?"

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA detach_inflight;
    SELECT 'active rows', count() FROM detach_inflight;
    SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'detach_inflight';
    ALTER TABLE detach_inflight ATTACH PARTITION tuple();
    SELECT 'attached again', k FROM detach_inflight;
    DROP TABLE detach_inflight SYNC;
"
