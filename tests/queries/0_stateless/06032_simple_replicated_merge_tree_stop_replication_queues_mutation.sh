#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about another table engine.

# `SYSTEM STOP REPLICATION QUEUES` keeps the replica from obtaining the parts of the common set.
# A mutation that is created after that is not applied until the queues are started:
# the replica does not assign the mutation of a part, because it would have to obtain the result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;

    INSERT INTO t VALUES (1, 0);

    SYSTEM STOP REPLICATION QUEUES t;
    ALTER TABLE t UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 0;
"

# Nothing happens in background, so there is nothing to wait for: the replica is given some time to apply the mutation
# if it does not respect the stopped queues.
for _ in {1..10}
do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't'") == 1 ]] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'the queues are stopped', v FROM t SETTINGS apply_mutations_on_fly = 0;
    SELECT 'the mutation is done', is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't';
    SELECT 'parts', name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;

    SYSTEM START REPLICATION QUEUES t;

    -- It waits for all mutations.
    ALTER TABLE t DELETE WHERE 0 SETTINGS mutations_sync = 2;

    SELECT 'the queues are started', v FROM t SETTINGS apply_mutations_on_fly = 0;
    SELECT 'unfinished mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't' AND NOT is_done;

    DROP TABLE t SYNC;
"
