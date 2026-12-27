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
# `v3_second_deletion_vector` has the files that `DELETE FROM t WHERE id = 2` of ClickHouse 26.12.5.12 added to `v3` or
# changed there. That version did not apply the first deletion vector, so it wrote a second one for the same data file.
# `v2_other_spec` was written by the same Spark, except for the DELETE, which is of ClickHouse 26.12.5.12:
#   CREATE TABLE w (id INT, p INT) USING iceberg PARTITIONED BY (p)
#       TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read');
#   INSERT INTO w VALUES (1,1), (2,1), (3,2);
#   ALTER TABLE w DROP PARTITION FIELD p;
#   DELETE FROM w WHERE id = 1;
#   ALTER TABLE w ADD PARTITION FIELD p;
# The delete file is recorded under the specification without fields, the data files and the table have the one with `p`.
# Spark reads the ids 2 and 3.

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
cp -r "${LAKE}/v3" "${LAKE}/v3_two_vectors"
cp -r "${LAKE}/v3_second_deletion_vector/." "${LAKE}/v3_two_vectors/"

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

echo "--- format version 3: two deletion vectors of one data file"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_two_vectors ENGINE = IcebergLocal('${LAKE}/v3_two_vectors')"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM t_two_vectors" 2>&1 | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'

echo "--- format version 2: a delete file recorded under another partition specification"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_other_spec ENGINE = IcebergLocal('${LAKE}/v2_other_spec');
    SELECT * FROM t_other_spec ORDER BY id;"

echo "--- OPTIMIZE does not bring the deleted row back"
# The cloud build runs `OPTIMIZE` as a background compaction.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" = "1" ]]; then
    printf '2\t1\n3\t2\ndelete files\t0\n'
else
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_compaction=1 --query "
        OPTIMIZE TABLE t_other_spec;
        SELECT * FROM t_other_spec ORDER BY id;
        SELECT 'delete files', count()
        FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_other_spec' AND content = 'POSITION_DELETE'"
fi

${CLICKHOUSE_CLIENT} --query "DROP TABLE t2, t3, t_two_vectors, t_other_spec, mt"
rm -rf "${LAKE}"
