#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# no-shared-merge-tree: the test is about the merges that the replicas of ReplicatedMergeTree execute

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After ALTER TABLE ... MODIFY ORDER BY, background merges rewrite the data parts that have the previous sorting key,
# and every replica of ReplicatedMergeTree gets the same parts out of these merges: the rows are sorted in an order
# that does not depend on how they are read.

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_modify_key_bg_r1 SYNC;
    DROP TABLE IF EXISTS t_modify_key_bg_r2 SYNC;
"

for replica in r1 r2; do
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE t_modify_key_bg_${replica} (a UInt64, b UInt64, c String)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_bg', '${replica}')
        PARTITION BY intDiv(a, 10000) ORDER BY a
        SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
            merge_parts_with_previous_sorting_key = 1, always_fetch_merged_part = 0"
done

# Many rows have the same value of the new sorting key.
$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "
    INSERT INTO t_modify_key_bg_r1 SELECT number, number % 10, toString(number) FROM numbers(10000);
    INSERT INTO t_modify_key_bg_r2 SELECT number + 10000, number % 10, toString(number) FROM numbers(10000);
    SYSTEM SYNC REPLICA t_modify_key_bg_r1;
    SYSTEM SYNC REPLICA t_modify_key_bg_r2;
"

$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 --alter_sync 2 -q "ALTER TABLE t_modify_key_bg_r1 MODIFY ORDER BY b"

for _ in $(seq 1 600); do
    parts_with_previous_key=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.parts
        WHERE database = currentDatabase() AND table IN ('t_modify_key_bg_r1', 't_modify_key_bg_r2') AND active AND sorting_key_version != 1")
    [ "$parts_with_previous_key" = "0" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA t_modify_key_bg_r1;
    SYSTEM SYNC REPLICA t_modify_key_bg_r2;

    SELECT table, partition, rows, sorting_key_version FROM system.parts
    WHERE database = currentDatabase() AND table IN ('t_modify_key_bg_r1', 't_modify_key_bg_r2') AND active ORDER BY table, partition;

    SELECT 'the replicas have the same parts',
        (SELECT groupArray((name, hash_of_all_files)) FROM (SELECT name, hash_of_all_files FROM system.parts
            WHERE database = currentDatabase() AND table = 't_modify_key_bg_r1' AND active ORDER BY name))
        = (SELECT groupArray((name, hash_of_all_files)) FROM (SELECT name, hash_of_all_files FROM system.parts
            WHERE database = currentDatabase() AND table = 't_modify_key_bg_r2' AND active ORDER BY name));

    SELECT _partition_id, arraySort(groupArray(b)) = groupArray(b)
    FROM (SELECT _partition_id, b FROM t_modify_key_bg_r2 ORDER BY _partition_id, _part_offset)
    GROUP BY _partition_id ORDER BY _partition_id;

    SELECT count(), sum(a), sum(b) FROM t_modify_key_bg_r1;
    SELECT count(), sum(a), sum(b) FROM t_modify_key_bg_r2;

    DROP TABLE t_modify_key_bg_r1 SYNC;
    DROP TABLE t_modify_key_bg_r2 SYNC;
"
