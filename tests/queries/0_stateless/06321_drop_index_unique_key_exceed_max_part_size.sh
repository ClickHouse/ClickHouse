#!/usr/bin/env bash
# Tags: no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-async-insert, no-fasttest
# Tag no-parallel: the failpoint shrinks the mutation budget of every table on the server
# no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-async-insert: UNIQUE KEY does not support them

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_max_part_size" 2>/dev/null || true' EXIT

CLIENT="$CLICKHOUSE_CLIENT --enable_unique_key=1"

# DROP INDEX on a part over the free-space budget is admitted when it only hardlinks the part, but a
# UNIQUE KEY part copies the delete bitmaps it holds, so it must stay postponed like any rewrite.
# Merges are blocked so that the newer part keeps the bitmap of the rows it replaced.
$CLIENT --query "
    CREATE TABLE drop_index_unique_key (k UInt64, v String, INDEX idx_v v TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k UNIQUE KEY k
    SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, packed_skip_index_max_bytes = 0,
             always_use_copy_instead_of_hardlinks = 0,
             max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

    INSERT INTO drop_index_unique_key SELECT number, 'old' FROM numbers(1000);
    INSERT INTO drop_index_unique_key SELECT number * 2, 'new' FROM numbers(500);
"

$CLIENT --query "
    SELECT 'fixture', count(), sum(rows), groupUniqArray(part_type), groupUniqArray(part_storage_type)
    FROM system.parts
    WHERE database = currentDatabase() AND table = 'drop_index_unique_key' AND active;

    SELECT 'fixture', 'live_rows', count() FROM drop_index_unique_key;
"

$CLIENT --query "
    SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_max_part_size;
    ALTER TABLE drop_index_unique_key DROP INDEX idx_v SETTINGS alter_sync = 0;
"

for _ in $(seq 1 300); do
    result=$($CLIENT --query "
        SELECT count() FROM system.mutations
        WHERE database = currentDatabase() AND table = 'drop_index_unique_key'
          AND NOT is_done AND notEmpty(parts_postpone_reasons)
    ")
    [ "$result" -gt 0 ] && break
    sleep 0.1
done

$CLIENT --query "
    SELECT
        'postponed',
        arrayExists(reason -> reason = 'Exceed max source part size', mapValues(parts_postpone_reasons)),
        'no_failure',
        empty(latest_fail_reason)
    FROM system.mutations
    WHERE database = currentDatabase() AND table = 'drop_index_unique_key' AND NOT is_done;
"

# Without the failpoint the mutation runs as usual.
$CLIENT --query "SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_max_part_size"

for _ in $(seq 1 600); do
    result=$($CLIENT --query "
        SELECT count() FROM system.mutations
        WHERE database = currentDatabase() AND table = 'drop_index_unique_key' AND NOT is_done
    ")
    [ "$result" -eq 0 ] && break
    sleep 0.1
done

$CLIENT --query "
    SELECT 'pending', countIf(NOT is_done), 'failed', countIf(notEmpty(latest_fail_reason)) FROM system.mutations
    WHERE database = currentDatabase() AND table = 'drop_index_unique_key';

    SELECT 'indices_left', count() FROM system.data_skipping_indices
    WHERE database = currentDatabase() AND table = 'drop_index_unique_key';

    SELECT 'live_rows', count(), countIf(v = 'new') FROM drop_index_unique_key;

    DROP TABLE drop_index_unique_key SYNC;
"
