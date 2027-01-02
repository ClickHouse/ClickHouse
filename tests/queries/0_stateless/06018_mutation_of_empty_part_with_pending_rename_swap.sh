#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database, no-shared-merge-tree: the test checks plain MergeTree mutation ids and part names, and ReplicatedMergeTree replica part names.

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

# Every replica mutates the empty part itself: none has to refetch it because its bytes differ.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_rename_empty_r1;
    DROP TABLE IF EXISTS t_rename_empty_r2;
    CREATE TABLE t_rename_empty_r1 (id UInt32, x UInt64, y UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rename_empty_rmt', 'r1') ORDER BY id
        SETTINGS assign_part_uuids = 1, remove_empty_parts = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    CREATE TABLE t_rename_empty_r2 (id UInt32, x UInt64, y UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rename_empty_rmt', 'r2') ORDER BY id
        SETTINGS assign_part_uuids = 1, remove_empty_parts = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    SET insert_keeper_fault_injection_probability = 0;
    INSERT INTO t_rename_empty_r1 SELECT number, number * 3, 999999 FROM numbers(64);
    SYSTEM SYNC REPLICA t_rename_empty_r2;
    ALTER TABLE t_rename_empty_r1 DELETE WHERE 1 SETTINGS mutations_sync = 2;
    ALTER TABLE t_rename_empty_r1 RENAME COLUMN x TO old_x, RENAME COLUMN y TO x SETTINGS alter_sync = 2, mutations_sync = 2;
    SYSTEM FLUSH LOGS part_log;
    SELECT count() FROM system.part_log
    WHERE event_date >= yesterday() AND database = currentDatabase()
        AND table IN ('t_rename_empty_r1', 't_rename_empty_r2') AND event_type = 'MutatePart' AND error != 0;
    SELECT table, name, rows, uuid != toUUID('00000000-0000-0000-0000-000000000000') FROM system.parts
    WHERE database = currentDatabase() AND table IN ('t_rename_empty_r1', 't_rename_empty_r2') AND active ORDER BY table;
    DROP TABLE t_rename_empty_r1;
    DROP TABLE t_rename_empty_r2;
"
