#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-merge-tree
# Tag no-replicated-database, no-ordinary-database: the full-definition ATTACH below needs the explicit UUID of an Atomic database.
# Tag no-shared-merge-tree: the engine does not accept the PREVIOUS ORDER BY clauses.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table with previous sorting keys cannot have a column named _part_offset: it hides the virtual column that merges
# and FINAL use to keep the order of the rows with equal keys when they sort a data part with a previous sorting key.
# A definition that the user writes is checked: in CREATE, and also in ATTACH with the whole definition, which does not
# take the definition from the stored metadata.

# A full-definition ATTACH warns on stderr.
CLIENT="$CLICKHOUSE_CLIENT --server_logs_file=/dev/null --allow_reserved_column_names 1 --allow_experimental_modify_sorting_key 1"

echo "-- ATTACH with the whole definition"
$CLIENT -q "ATTACH TABLE t_previous_keys_part_offset UUID '$($CLIENT -q "SELECT generateUUIDv4()")' (a UInt64, b UInt64, _part_offset UInt64)
            ENGINE = ReplacingMergeTree ORDER BY b PREVIOUS ORDER BY a" 2>&1 | grep -o -m1 "cannot have a column named _part_offset"
$CLIENT -q "EXISTS TABLE t_previous_keys_part_offset"

echo "-- CREATE"
$CLIENT -q "CREATE TABLE t_previous_keys_part_offset (a UInt64, b UInt64, _part_offset UInt64)
            ENGINE = ReplacingMergeTree ORDER BY b PREVIOUS ORDER BY a" 2>&1 | grep -o -m1 "cannot have a column named _part_offset"
$CLIENT -q "EXISTS TABLE t_previous_keys_part_offset"

echo "-- without the column the definition is accepted, and the column cannot be added"
$CLIENT -q "ATTACH TABLE t_previous_keys_part_offset UUID '$($CLIENT -q "SELECT generateUUIDv4()")' (a UInt64, b UInt64, c UInt64)
            ENGINE = ReplacingMergeTree ORDER BY b PREVIOUS ORDER BY a"
$CLIENT -q "EXISTS TABLE t_previous_keys_part_offset"
$CLIENT -q "ALTER TABLE t_previous_keys_part_offset ADD COLUMN _part_offset UInt64" 2>&1 | grep -o -m1 "cannot have a column named _part_offset"
$CLIENT -q "ALTER TABLE t_previous_keys_part_offset RENAME COLUMN c TO _part_offset" 2>&1 | grep -o -m1 "cannot have a column named _part_offset"

$CLIENT -q "DROP TABLE t_previous_keys_part_offset"
