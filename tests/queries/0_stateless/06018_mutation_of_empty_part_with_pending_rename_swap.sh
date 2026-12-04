#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database, no-shared-merge-tree: the test checks plain MergeTree mutation ids and part names.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CURDIR"/mergetree_mutations.lib

# A RENAME COLUMN swap is still pending when TRUNCATE covers the part with an empty part, which keeps
# the old data version but already has the renamed columns. The mutation must still finish on it.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_rename_empty;
    CREATE TABLE t_rename_empty (id UInt32, x UInt64, y UInt64) ENGINE = MergeTree ORDER BY id
        SETTINGS remove_empty_parts = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    INSERT INTO t_rename_empty SELECT number, number * 3, 999999 FROM numbers(64);
    SYSTEM STOP MERGES t_rename_empty;
    -- Both at query level: the ALTER must not wait for its mutation while merges are stopped.
    ALTER TABLE t_rename_empty RENAME COLUMN x TO old_x, RENAME COLUMN y TO x SETTINGS alter_sync = 0, mutations_sync = 0;
    TRUNCATE TABLE t_rename_empty;
    SYSTEM START MERGES t_rename_empty;
"

wait_for_mutation "t_rename_empty" "mutation_2.txt"

$CLICKHOUSE_CLIENT -q "
    SELECT DISTINCT mutation_id, is_done, latest_fail_reason FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_rename_empty';
    SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't_rename_empty' AND active;
    SELECT column, type FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_rename_empty' AND active AND NOT startsWith(column, '_')
    ORDER BY column;
    INSERT INTO t_rename_empty VALUES (1, 2, 3);
    SELECT * FROM t_rename_empty;
    CHECK TABLE t_rename_empty SETTINGS check_query_single_value_result = 1;
    DROP TABLE t_rename_empty;
"
