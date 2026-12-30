#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database: the test creates replicas explicitly.

# A mutation of a `ReplicatedMergeTree` may wait for a part which is not created yet: the result of
# a merge which is still in the replication queue. Such a part is listed in `parts_to_do`, but the
# merge selecting task considers only existing data parts, so no reason was recorded and the mutation
# looked as if it was never scheduled. Now `parts_postpone_reasons` explains what it is waiting for.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# shellcheck source=./mergetree_mutations.lib
. "$CURDIR"/mergetree_mutations.lib

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS rmt_virtual_r1 SYNC;
        DROP TABLE IF EXISTS rmt_virtual_r2 SYNC;
    " 2>/dev/null || true
}
trap cleanup EXIT

# Disable fault injection: part names are non-deterministic in case of insert retries.
$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;

    DROP TABLE IF EXISTS rmt_virtual_r1 SYNC;
    DROP TABLE IF EXISTS rmt_virtual_r2 SYNC;

    -- number_of_free_entries_in_pool_to_execute_mutation = 0: a busy shared pool must not
    -- replace the reason with a reason for all parts.
    CREATE TABLE rmt_virtual_r1 (id UInt64, num UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_virtual', 'r1') ORDER BY id
    SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0;
    CREATE TABLE rmt_virtual_r2 (id UInt64, num UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_virtual', 'r2') ORDER BY id
    SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0;

    -- Stop merges on both replicas, so that neither of them merges the source parts on its own.
    SYSTEM STOP MERGES rmt_virtual_r1;
    SYSTEM STOP MERGES rmt_virtual_r2;
    INSERT INTO rmt_virtual_r1 VALUES (1, 1);
    INSERT INTO rmt_virtual_r1 VALUES (2, 2);
    -- LIGHTWEIGHT: wait only for the source parts, not for a merge which can be assigned (but not executed) meanwhile.
    SYSTEM SYNC REPLICA rmt_virtual_r2 LIGHTWEIGHT;

    -- The merge is executed by r1, but stays in the queue of r2.
    SYSTEM STOP FETCHES rmt_virtual_r2;
    SYSTEM START MERGES rmt_virtual_r1;
    -- If r1 has already merged the parts in background, do not rewrite the result.
    OPTIMIZE TABLE rmt_virtual_r1 FINAL SETTINGS optimize_skip_merged_partitions = 1, alter_sync = 1;

    ALTER TABLE rmt_virtual_r1 UPDATE num = num + 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
"

reason_pattern='Part is not created yet, waiting for queue entry queue-% (MERGE_PARTS)%'

# Load the queued merge and the mutation into the queue of r2 without waiting for their execution.
$CLICKHOUSE_CLIENT --query "SYSTEM SYNC REPLICA rmt_virtual_r2 PULL"

$CLICKHOUSE_CLIENT --query "
    SELECT mutation_id, parts_to_do_names, mapKeys(parts_postpone_reasons),
        arrayAll(x -> x LIKE '$reason_pattern', mapValues(parts_postpone_reasons)), is_done
    FROM system.mutations
    WHERE database = currentDatabase() AND table = 'rmt_virtual_r2'
    ORDER BY mutation_id;
"

$CLICKHOUSE_CLIENT --query "
    SYSTEM START FETCHES rmt_virtual_r2;
    SYSTEM START MERGES rmt_virtual_r2;
"

wait_for_mutation "rmt_virtual_r2" "0000000000"

$CLICKHOUSE_CLIENT --query "
    SYSTEM SYNC REPLICA rmt_virtual_r2;
    SELECT mutation_id, parts_to_do_names, parts_postpone_reasons, is_done
    FROM system.mutations
    WHERE database = currentDatabase() AND table = 'rmt_virtual_r2'
    ORDER BY mutation_id;
    SELECT id, num FROM rmt_virtual_r2 ORDER BY id;
"
