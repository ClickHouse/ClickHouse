#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: the test enables a process-wide failpoint (`mt_mutate_task_pause_after_prepare`).
# no-replicated-database, no-shared-merge-tree: the test checks plain MergeTree mutation setting snapshots.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_after_prepare" 2>/dev/null || true
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS mutation_setting_race" 2>/dev/null || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS mutation_setting_race;
    CREATE TABLE mutation_setting_race (id UInt64, m Map(String, UInt64))
    ENGINE = MergeTree ORDER BY id
    SETTINGS
        serialization_info_version = 'with_types',
        map_serialization_version = 'basic',
        map_serialization_version_for_zero_level_parts = 'basic',
        map_normalize_keys = 0,
        min_bytes_for_wide_part = 1000000000,
        min_rows_for_wide_part = 1000000000;
    INSERT INTO mutation_setting_race VALUES (0, {'z': 1, 'a': 2}), (1, {'z': 1, 'a': 2});
    ALTER TABLE mutation_setting_race MODIFY SETTING map_normalize_keys = 1;
"

# Pause the mutation after `getColumnsForNewDataPart` chooses the output stamp (`map_normalize_keys = true`),
# then disable `map_normalize_keys` concurrently before the mutation writes its blocks.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_after_prepare"
$CLICKHOUSE_CLIENT --mutations_sync 0 -q "ALTER TABLE mutation_setting_race DELETE WHERE id = 0"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT mt_mutate_task_pause_after_prepare PAUSE"

$CLICKHOUSE_CLIENT -q "ALTER TABLE mutation_setting_race MODIFY SETTING map_normalize_keys = 0"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_after_prepare"
wait_for_all_mutations "mutation_setting_race"

# Because the mutation snapshotted `map_normalize_keys = 1` when stamping the output part,
# the written block must be normalized to match the stamp: direct `m.key_a` ordered lookup
# and full-map `m['a']` must both return 2 and `mapKeys(m)` must be sorted.
$CLICKHOUSE_CLIENT -q "
    SELECT m.key_a, m.key_z, mapKeys(m) FROM mutation_setting_race;
    SELECT m['a'], m['z'] FROM mutation_setting_race SETTINGS optimize_functions_to_subcolumns = 0;
"
