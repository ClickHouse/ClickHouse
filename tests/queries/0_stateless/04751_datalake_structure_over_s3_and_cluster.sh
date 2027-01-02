#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Random settings limits: optimize_read_in_order=(1, None)
# Tag no-fasttest: Depends on Avro and Parquet
# Tag no-msan: DeltaKernel is not compiled with msan
# The clamp keeps read-in-order on: without it the sort always runs, whatever the sorting key is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DELTA="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta"
mkdir -p "${USER_FILES_PATH}"
cp -r "${CUR_DIR}/data_delta_lake/struct_column_mapping" "${DELTA}"
# Read-only committed fixture, shared like iceberg_sorted_order_test below.
EQDEL="deletes_db/eq_deletes_table"

CH="${CLICKHOUSE_CLIENT}"

# Runs a group of queries in one client session. An unexpected error aborts the rest of the session,
# so a query expecting one either carries a `serverError` hint (which the client consumes, leaving the
# session alive) or goes last in its group; a query whose output is piped keeps its own client.
batch() { ${CH} -n; }

batch <<SQL
SET allow_experimental_insert_into_iceberg = 1;
SELECT '-- iceberg cluster: a worker keeps declared columns that the metadata does not have';
-- The snapshot must not overwrite the declared columns on the shard, or a column that exists only in
-- the declared structure would not be found there. Rows are required: on an empty table no
-- reader runs, so the extraction that has to find zzz is never reached, and the row count is part of
-- the oracle because groupArray skips NULLs.
CREATE TABLE ice14 (id Int64, data String) ENGINE = IcebergS3(s3_conn, filename='${CLICKHOUSE_DATABASE}_ice14/') ORDER BY id;
INSERT INTO ice14 SELECT number, 'x' FROM numbers(2);
SELECT count(), countIf(zzz IS NULL), any(toTypeName(zzz)) FROM icebergS3Cluster('test_cluster_two_shards_localhost', s3_conn, filename='${CLICKHOUSE_DATABASE}_ice14/', format='Parquet', structure='zzz Nullable(String)');
SELECT '-- iceberg cluster: a DEFAULT declared in the structure is not honored, on either branch';
-- A named collection and an explicit URL reach different argument-rewriting branches, and only the
-- explicit one rewrites the key-value arguments in place, so both are covered, together with the
-- non-cluster read that is their reference. All three leave a defaulted declaration to the lake
-- schema, so the column only the declaration has is unknown on the initiator and on the shard alike.
SELECT count(), sum(zzz) FROM icebergS3Cluster('test_cluster_two_shards_localhost', s3_conn, filename='${CLICKHOUSE_DATABASE}_ice14/', format='Parquet', structure='zzz UInt64 DEFAULT 42'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT count(), sum(zzz) FROM icebergS3Cluster('test_cluster_two_shards_localhost', 'http://localhost:11111/test/${CLICKHOUSE_DATABASE}_ice14/', 'test', 'testtest', format='Parquet', structure='zzz UInt64 DEFAULT 42'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT count(), sum(zzz) FROM icebergS3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_ice14/', 'test', 'testtest', format='Parquet', structure='zzz UInt64 DEFAULT 42'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT '-- iceberg cluster: a structure given as a constant expression is dispatched';
-- A key-value value may be any constant expression, not just a literal.
SELECT count(), countIf(zzz IS NULL) FROM icebergS3Cluster('test_cluster_two_shards_localhost', 'http://localhost:11111/test/${CLICKHOUSE_DATABASE}_ice14/', 'test', 'testtest', format='Parquet', structure=concat('zzz Nullable', '(String)'));
SELECT '-- iceberg: a declared type that reorders the key column is not ordered by the metadata key';
-- Rows 2, 9, 10 differ numerically and lexicographically, so a read in the order of the metadata key returns them in
-- the wrong order for a String. The fixture is committed because read-in-order needs a per-file sort_order_id matching
-- the table's default-sort-order-id, which ClickHouse's own writer leaves NULL.
SELECT groupArray(id) FROM (SELECT id FROM icebergS3(s3_conn, filename='iceberg_sorted_order_test/', format='Parquet', structure='id String') ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM icebergS3Cluster('test_cluster_two_shards_localhost', s3_conn, filename='iceberg_sorted_order_test/', format='Parquet', structure='id String') ORDER BY id);
-- The same table is read in order when the declaration keeps the type of the key.
SELECT groupArray(id) FROM (SELECT id FROM icebergS3(s3_conn, filename='iceberg_sorted_order_test/', format='Parquet', structure='id Int64') ORDER BY id);
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id FROM icebergS3(s3_conn, filename='iceberg_sorted_order_test/', format='Parquet', structure='id Int64') ORDER BY id);
SELECT '-- iceberg: a retyped filter column is read as declared where equality deletes are applied';
-- The declared String puts 1000..1009 below '2' while the lake Int32 does not, so the two row sets are
-- 92 and 2. WHERE, PREWHERE and a lake-typed oracle must all report 92; declaring the lake's own type
-- instead is the pair that keeps 2, and the unfiltered query shows the deletes are still applied. Ids
-- reaching four digits are what separate the row sets, and no writer emits equality deletes, so the
-- fixture is committed.
SELECT countIf(toString(id) < '2') FROM icebergS3(s3_conn, filename='${EQDEL}');
SELECT count() FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id String, name String') WHERE id < '2';
-- Returning only the other column is what lets the mover put this same WHERE into PREWHERE, so no
-- explicit PREWHERE is needed to reach it; the mover is pinned because it is randomized off.
SELECT count(name) FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id String, name String') WHERE id < '2' SETTINGS parallel_replicas_for_cluster_engines = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT count() FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id String, name String') PREWHERE id < '2' SETTINGS parallel_replicas_for_cluster_engines = 0;
SELECT count() FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id Nullable(Int32), name Nullable(String)') PREWHERE id < 2 SETTINGS parallel_replicas_for_cluster_engines = 0;
SELECT any(toTypeName(id)), count() FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id String, name String');
SELECT '-- iceberg: a filter that the reader cannot apply is applied after the read where equality deletes are applied';
-- The reader returns \`name\` whole, and the second WHERE still needs the result of its part that is moved to PREWHERE.
SELECT count(id) FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id Nullable(Int32), \`name.size\` Nullable(UInt64)') WHERE \`name.size\` = 6 SETTINGS parallel_replicas_for_cluster_engines = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT count(id) FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet') WHERE name.size = 6 AND id < 15 SETTINGS parallel_replicas_for_cluster_engines = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT '-- iceberg: a retyped sort column is ordered as declared where equality deletes are applied';
-- The reader returns the Int32 of the file, and '998' as a running threshold of the declared String is not a bound for it.
SELECT groupArray(id) FROM (SELECT id FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id String, name String') ORDER BY id DESC LIMIT 3) SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_variable_length_types = 0, query_plan_max_limit_for_top_k_optimization = 0, max_threads = 1, parallel_replicas_for_cluster_engines = 0;
SQL
# The files of this table do take the running threshold when the declaration keeps the types of the lake, so
# the query above depends on not using it. Its own query id.
QID_TOPK="04751-topk-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_TOPK}" -q "SELECT groupArray(id) FROM (SELECT id FROM icebergS3(s3_conn, filename='${EQDEL}', format='Parquet', structure='id Nullable(Int32), name Nullable(String)') ORDER BY id LIMIT 3) SETTINGS use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 0, max_threads = 1, parallel_replicas_for_cluster_engines = 0"
batch <<SQL
SYSTEM FLUSH LOGS query_log;
SELECT max(ProfileEvents['ParquetTopKSkippedRowGroups']) > 0 FROM system.query_log WHERE query_id = '${QID_TOPK}' AND type = 'QueryFinish' AND current_database = currentDatabase();
SELECT '-- control: a declared DEFAULT is still honored where it always was';
-- The lake formats whose schema reload is not a user opt-in are the only ones this policy reaches, so
-- a declared default has to keep working on the others and on plain object storage. Without these two
-- queries a policy applied to every table function would read as green.
SELECT count(), sum(zzz) FROM s3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_ice14/**.parquet', 'test', 'testtest', 'Parquet', 'zzz UInt64 DEFAULT 42');
-- deltaLake reaches its column mapping with the declared name whether or not a default is attached, so
-- it answers the same way it always has.
SELECT groupArray(zzz) FROM deltaLakeLocal('${DELTA}', 'Parquet', 'zzz UInt64 DEFAULT 42'); -- { serverError INCORRECT_DATA }
DROP TABLE IF EXISTS ice14;
SQL
rm -rf "${DELTA}"
