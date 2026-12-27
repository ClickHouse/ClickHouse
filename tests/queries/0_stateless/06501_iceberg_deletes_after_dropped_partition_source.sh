#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-replicated-database: every replica would run the DELETE on the same files.

# Deletion vectors and position delete files of one data file apply to it although its manifest lost the partition value.
# `data_iceberg/deletes_after_dropped_partition_source/v2` and `v3` were written by Spark 4.0.0 with Iceberg 1.11.0:
#   CREATE TABLE t (id INT, p INT, name STRING) USING iceberg PARTITIONED BY (p)
#       TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read'); -- '3' for v3
#   INSERT INTO t VALUES (1,1,'a'), (2,1,'b'), (3,2,'c'), (4,2,'d');
#   INSERT INTO t VALUES (5,1,'e'), (6,1,'f');
#   DELETE FROM t WHERE id = 1;
#   ALTER TABLE t DROP PARTITION FIELD p;
#   ALTER TABLE t DROP COLUMN p;
#   INSERT INTO t VALUES (7,'g');
# The last INSERT merges the manifests of the first two under the schema without `p`, so there `p` is NULL, while the
# manifest of the DELETE still has `p = 1`. Spark reads the ids 2 to 7.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The join order and the labels of the plan depend on these; most are randomized.
PINS="--query_plan_optimize_join_order_randomize=0 --query_plan_optimize_join_order_limit=10
    --query_plan_optimize_join_order_algorithm=greedy --query_plan_join_swap_table=auto
    --use_hash_table_stats_for_join_reordering=0 --collect_hash_table_stats_during_joins=0
    --enable_join_runtime_filters=0 --enable_parallel_replicas=0 --enable_join_transitive_predicates=0
    --query_plan_propagate_predicate_across_join=0 --use_statistics=1 --materialize_statistics_on_insert=1
    --explain_query_plan_default=legacy --use_datalake_metadata_statistics=1"

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
cp -r "${CUR_DIR}/data_iceberg/deletes_after_dropped_partition_source/." "${LAKE}/"

${CLICKHOUSE_CLIENT} ${PINS} --query "
    CREATE TABLE mt (k Int32) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, auto_statistics_types = 'uniq';
    INSERT INTO mt SELECT number FROM numbers(1000);"

for version in 2 3; do
    echo "--- format version ${version}: the rows, and their estimate for the join order"
    ${CLICKHOUSE_CLIENT} ${PINS} --query "
        CREATE TABLE t${version} ENGINE = IcebergLocal('${LAKE}/v${version}');
        SELECT * FROM t${version} ORDER BY id;
        SELECT trimLeft(explain)
        FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM mt JOIN t${version} AS t ON mt.k = t.id)
        WHERE explain LIKE '%Join: %'"

    echo "--- format version ${version}: a DELETE in the data file that already has deleted rows"
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
        DELETE FROM t${version} WHERE id = 2;
        SELECT * FROM t${version} ORDER BY id;
        SELECT 'delete files', count(), 'deleted rows', sum(record_count)
        FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't${version}' AND content = 'POSITION_DELETE'"
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE t2, t3, mt"
rm -rf "${LAKE}"
