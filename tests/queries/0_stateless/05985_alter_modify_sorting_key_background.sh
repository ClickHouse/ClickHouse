#!/usr/bin/env bash
# Tags: no-shared-merge-tree
# no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After ALTER TABLE ... MODIFY ORDER BY, background merges rewrite the data parts that have the previous sorting key,
# one by one, when they have nothing else to merge.

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_modify_key_background"

# Every INSERT goes to a partition of its own, so the parts are never merged with each other.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_modify_key_background (a UInt64, b UInt64)
    ENGINE = MergeTree PARTITION BY intDiv(a, 1000) ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0"

$CLICKHOUSE_CLIENT -q "INSERT INTO t_modify_key_background SELECT number, 1000 - number FROM numbers(1000)"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_modify_key_background SELECT number + 1000, 2000 - number FROM numbers(1000)"

$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 -q "ALTER TABLE t_modify_key_background MODIFY ORDER BY b"

$CLICKHOUSE_CLIENT -q "INSERT INTO t_modify_key_background SELECT number + 2000, 3000 - number FROM numbers(1000)"

for _ in $(seq 1 600); do
    parts_with_previous_key=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.parts
        WHERE database = currentDatabase() AND table = 't_modify_key_background' AND active AND sorting_key_version != 1")
    [ "$parts_with_previous_key" = "0" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SELECT partition, rows, sorting_key_version FROM system.parts
    WHERE database = currentDatabase() AND table = 't_modify_key_background' AND active ORDER BY partition"

$CLICKHOUSE_CLIENT -q "
    SELECT _partition_id, arraySort(groupArray(b)) = groupArray(b)
    FROM (SELECT _partition_id, b FROM t_modify_key_background ORDER BY _partition_id, _part_offset)
    GROUP BY _partition_id ORDER BY _partition_id"

$CLICKHOUSE_CLIENT -q "SELECT count(), sum(a), sum(b) FROM t_modify_key_background"
$CLICKHOUSE_CLIENT -q "SELECT a FROM t_modify_key_background WHERE b = 1500 SETTINGS max_rows_to_read = 300"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_modify_key_background"
