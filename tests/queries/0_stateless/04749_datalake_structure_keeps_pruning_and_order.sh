#!/usr/bin/env bash
# Tags: no-fasttest
# Random settings limits: optimize_read_in_order=(1, None)
# Tag no-fasttest: Depends on Avro and Parquet
# The clamp above pins optimize_read_in_order because the sorting-key queries assert whether
# read-in-order was taken, which optimize_read_in_order=0 disables outright. Everything else
# stays randomized.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The paimon fixture here has partition keys, unlike paimon_no_partition: with none, no partition
# key condition is ever built and a partition-pruning query would read the same either way.
PAIMONP="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_paimonp"
ICE="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_ice"
NEST="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_nest"
mkdir -p "${USER_FILES_PATH}"
cp -r "${CUR_DIR}/data_minio/paimon_all_types" "${PAIMONP}"
cp -r "${CUR_DIR}/data_minio/iceberg_nested_sort_order" "${NEST}"
# The same table after another column was renamed: its files belong to schema 0 and the table to schema 1.
cp -r "${PAIMONP}" "${PAIMONP}_renamed"
sed '0,/"id" : 0/s//"id" : 1/; s/"f_char"/"f_char_renamed"/' "${PAIMONP}/schema/schema-0" > "${PAIMONP}_renamed/schema/schema-1"
sed -i 's/"schemaId" : 0/"schemaId" : 1/' "${PAIMONP}_renamed/snapshot/snapshot-1"

CH="${CLICKHOUSE_CLIENT}"

# Runs a group of queries in one client session. An unexpected error aborts the rest of the session,
# so a query expecting one either carries a `serverError` hint (which the client consumes, leaving the
# session alive) or goes last in its group; a query whose output is piped keeps its own client.
batch() { ${CH} -n; }

batch <<SQL
SET allow_experimental_insert_into_iceberg = 1;
SELECT '-- iceberg: a retyped filter column does not prune manifest entries by the metadata type';
-- Two files, ids 0..3 and 10..13. Under the declared String six ids are below '2'; under the lake
-- Int64 only two are, so a manifest bound compared at the lake type drops the second file and the
-- four rows it holds. Needs no deletes and no explicit PREWHERE.
CREATE TABLE ice22 (id Int64, data String) ENGINE = IcebergLocal('${ICE}22/', 'Parquet');
INSERT INTO ice22 SELECT number, concat('r', toString(number)) FROM numbers(4);
INSERT INTO ice22 SELECT number + 10, concat('r', toString(number + 10)) FROM numbers(4);
SELECT groupArray(id) FROM (SELECT id FROM icebergLocal('${ICE}22/', 'Parquet', 'id String, data String') WHERE id < '2' ORDER BY id);
-- Declaring the lake's own type instead is the pair: the bound then means what the metadata means,
-- so the answer is the four rows below 4 rather than all eight. Whether an entry was pruned to reach
-- it is not observable here, and is left to the counter query further down.
SELECT groupArray(id) FROM (SELECT id FROM icebergLocal('${ICE}22/', 'Parquet', 'id Int64, data String') WHERE id < 4 ORDER BY id);
-- The same for a column that only an indexHint reads: nothing can be pruned by it, so all rows are left. With the
-- lake's own type for it the second file is pruned, although the other column is retyped.
SELECT count() FROM icebergLocal('${ICE}22/', 'Parquet', 'id String, data String') WHERE indexHint(id < '2') SETTINGS input_format_parquet_filter_push_down = 1;
SELECT countIf(data != '') FROM icebergLocal('${ICE}22/', 'Parquet', 'id Int64, data FixedString(8)') WHERE indexHint(id < 2) SETTINGS input_format_parquet_filter_push_down = 1;
SELECT '-- iceberg: a retyped filter column does not prune row groups by the file type on an evolved file';
-- ice22 above is written under the current schema, where a file's own type is also the lake's
-- current one. An unrelated ADD COLUMN makes this file schema-evolved instead, so the two part
-- company: the reader still prunes row groups and pages from the query filter, and a declared String
-- bound compared against the file's Int64 statistics discards the group holding every matching row.
-- The ids are 10..13 and 20, so lexicographic and numeric order disagree against '2', and the filter
-- still removes a row; single-digit ids order alike and the query could not fail.
CREATE TABLE ice23 (id Int64, data String) ENGINE = IcebergLocal('${ICE}23/', 'Parquet');
INSERT INTO ice23 SELECT id, concat('r', toString(id)) FROM values('id Int64', 10, 11, 12, 13, 20);
ALTER TABLE ice23 ADD COLUMN extra Nullable(String);
SELECT groupArray(id) FROM (SELECT id FROM icebergLocal('${ICE}23/', 'Parquet', 'id String, data String, extra Nullable(String)') WHERE id < '2' ORDER BY id);
-- A legal promotion with no declaration at all is the contrast, and it must keep pruning. Rows 0..4
-- are written required, then the column is relaxed to optional and 5 and NULL are added, so a bound
-- of 4 can only prune the first file. Manifest pruning would reach that file first and leave the
-- reader nothing to decide, so it is off here and the counter query below reads the reader's own work.
CREATE TABLE ice24 (id Int64, s String) ENGINE = IcebergLocal('${ICE}24/', 'Parquet');
INSERT INTO ice24 SELECT number, concat('v', toString(number)) FROM numbers(5);
ALTER TABLE ice24 MODIFY COLUMN id Nullable(Int64);
INSERT INTO ice24 VALUES (5, 'five'), (NULL, 'none');
SELECT '-- iceberg: a structure-bearing read does not keep the metadata sorting key';
-- A sorted iceberg table: the metadata sorting key is resolved against the metadata schema, so it
-- must not survive alongside a user-declared structure. An empty table counts as sorted, which is
-- what makes this reachable without a Spark-written fixture.
CREATE TABLE ice13 (id Int64, data String) ENGINE = IcebergLocal('${ICE}13/', 'Parquet') ORDER BY id;
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT * FROM icebergLocal('${ICE}13/', 'Parquet') ORDER BY id);
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id FROM icebergLocal('${ICE}13/', 'Parquet', 'id Nullable(Int64)') ORDER BY id);
SELECT '-- iceberg: a declared subset that omits a key column does not keep the metadata sorting key';
-- The query above retypes the key column; this one omits a key column instead. A declared subset that
-- drops the second component of (id, data) leaves the key describing a column that will not be
-- emitted, so it must be cleared too, even though the surviving prefix would still order correctly.
CREATE TABLE ice15 (id Int64, data String) ENGINE = IcebergLocal('${ICE}15/', 'Parquet') ORDER BY (id, data);
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT * FROM icebergLocal('${ICE}15/', 'Parquet') ORDER BY id);
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id FROM icebergLocal('${ICE}15/', 'Parquet', 'id Int64') ORDER BY id);
SELECT '-- iceberg: a nested sorting key is recognized as present when the declaration keeps its parent';
-- A sort order may point at a nested field, and the key expression then names the subcolumn (\`t.x\`),
-- so deciding whether the key still describes the declared columns has to resolve subcolumns and not
-- just top-level names. The fixture is committed because ClickHouse's own writer records source-id 0
-- for a nested ORDER BY, which reads back as an empty column name.
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id, t FROM icebergLocal('${NEST}/', 'Parquet', 'id Int64, t Tuple(x Int64)') ORDER BY t.x);
-- Reading it without a declaration keeps the key too, so the query above cannot pass because the fixture
-- is unsorted or unreadable.
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id, t FROM icebergLocal('${NEST}/', 'Parquet') ORDER BY t.x);
-- Omitting the nested key's parent entirely, and declaring that parent with a nested type the key
-- cannot be ordered by: both leave the key describing something the read will not emit.
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id FROM icebergLocal('${NEST}/', 'Parquet', 'id Int64') ORDER BY id);
SELECT countIf(explain LIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT id, t FROM icebergLocal('${NEST}/', 'Parquet', 'id Int64, t Tuple(x String)') ORDER BY t.x);
SELECT '-- iceberg: a nullable partition key declared non-nullable is not pruned against the metadata NULL';
-- A NULL partition value is compared as positive infinity while the two rows holding it read as the
-- declared type's default, so pruning that partition loses rows the filter matches. Both settings and
-- an unfiltered oracle over the same declaration must agree.
CREATE TABLE ice27 (p Nullable(Int64), d String) ENGINE = IcebergLocal('${ICE}27/', 'Parquet') PARTITION BY p;
INSERT INTO ice27 VALUES (NULL, 'n1'), (NULL, 'n2');
INSERT INTO ice27 VALUES (5, 'v5'), (7, 'v7');
SELECT count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') WHERE p = 0 SETTINGS use_iceberg_partition_pruning = 1, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') WHERE p = 0 SETTINGS use_iceberg_partition_pruning = 0, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT countIf(p = 0) FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') SETTINGS input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
-- Without the setting a NULL has no value of the declared type, whether it comes from the manifest or from the file.
SELECT count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') WHERE p = 0 SETTINGS input_format_null_as_default = 0, parallel_replicas_for_cluster_engines = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT '-- iceberg: a nullable column declared non-nullable is not aggregated from the manifest statistics';
-- The manifests count the two NULLs apart, while under this declaration they are zeros, so the manifests answer 2, 5, 7.
SELECT count(p), min(p), max(p) FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT countIf(explain LIKE '%Optimized trivial%') FROM (EXPLAIN SELECT count(p), min(p), max(p) FROM icebergLocal('${ICE}27/', 'Parquet', 'p Int64, d String') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0);
-- The same declaration with the metadata's own nullability still answers from the manifests.
SELECT count(p), min(p), max(p) FROM icebergLocal('${ICE}27/', 'Parquet', 'p Nullable(Int64), d String') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0;
SELECT countIf(explain LIKE '%Optimized trivial%') FROM (EXPLAIN SELECT count(p), min(p), max(p) FROM icebergLocal('${ICE}27/', 'Parquet', 'p Nullable(Int64), d String') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0);
SELECT '-- iceberg: a column that has NULLs only under the declared type is not counted from the manifest statistics';
-- No value of the column is a number, so all of them are NULL.
SELECT count(d), count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Nullable(Int64), d Nullable(Int32)') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0;
SELECT count(d), count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Nullable(Int64), d LowCardinality(Nullable(String))') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0;
SELECT countIf(explain LIKE '%Optimized trivial%') FROM (EXPLAIN SELECT count(d), count() FROM icebergLocal('${ICE}27/', 'Parquet', 'p Nullable(Int64), d LowCardinality(Nullable(String))') SETTINGS optimize_trivial_count_query = 1, optimize_trivial_min_max_query = 1, parallel_replicas_for_cluster_engines = 0);
SELECT '-- iceberg: a nullable column declared non-nullable reads the same from a file written before a schema change';
-- The bounds 5..7 of the row group leave the NULL out, although it reads as the 0 that the filter looks for.
CREATE TABLE ice28 (p Nullable(Int64), arr Array(Nullable(Int64)), d String) ENGINE = IcebergLocal('${ICE}28/', 'Parquet');
INSERT INTO ice28 VALUES (NULL, [NULL, 1], 'n'), (5, [5], 'v5'), (7, [7], 'v7');
ALTER TABLE ice28 ADD COLUMN extra Nullable(String);
SELECT groupArray(d) FROM icebergLocal('${ICE}28/', 'Parquet', 'p Int64, d String') WHERE p = 0 SETTINGS input_format_parquet_filter_push_down = 1, input_format_null_as_default = 1;
SELECT groupArray(d) FROM icebergLocal('${ICE}28/', 'Parquet', 'p Int64, d String') PREWHERE p = 0 SETTINGS input_format_parquet_filter_push_down = 1, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT arraySort(groupArray((p, arr))) FROM icebergLocal('${ICE}28/', 'Parquet', 'p Int64, arr Array(Int64)') SETTINGS input_format_null_as_default = 1;
-- The filter column is not returned here, and the NULL is an error all the same.
SELECT groupArray(d) FROM icebergLocal('${ICE}28/', 'Parquet', 'p Int64, d String') PREWHERE p = 0 SETTINGS input_format_null_as_default = 0, parallel_replicas_for_cluster_engines = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
-- The settings of the reader hold for such a file too: numbers outside the enum are kept, and a column that no schema has is an error.
SELECT arraySort(groupArray(toInt8(p))) FROM icebergLocal('${ICE}28/', 'Parquet', 'p Enum8(\'five\' = 5)') SETTINGS input_format_null_as_default = 1, check_conversion_from_numbers_to_enum = 0;
SELECT zzz FROM icebergLocal('${ICE}28/', 'Parquet', 'zzz UInt64') SETTINGS input_format_parquet_allow_missing_columns = 0; -- { serverError THERE_IS_NO_COLUMN }
SELECT '-- iceberg: a date outside the range of the declared type is an error before and after a schema change';
CREATE TABLE ice29 (d Date32, arr Array(Nullable(Date32))) ENGINE = IcebergLocal('${ICE}29/', 'Parquet');
INSERT INTO ice29 VALUES ('2200-01-01', ['2024-01-02', NULL, '2200-01-01']);
SELECT d FROM icebergLocal('${ICE}29/', 'Parquet', 'd Date'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT d FROM icebergLocal('${ICE}29/', 'Parquet', 'd DateTime(\'UTC\')') SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arr FROM icebergLocal('${ICE}29/', 'Parquet', 'arr Array(Nullable(Date))'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT d, arr FROM icebergLocal('${ICE}29/', 'Parquet', 'd Date, arr Array(Nullable(Date))') SETTINGS date_time_overflow_behavior = 'saturate';
ALTER TABLE ice29 ADD COLUMN extra Nullable(String);
SELECT d FROM icebergLocal('${ICE}29/', 'Parquet', 'd Date'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT d FROM icebergLocal('${ICE}29/', 'Parquet', 'd DateTime(\'UTC\')') SETTINGS date_time_overflow_behavior = 'throw'; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT arr FROM icebergLocal('${ICE}29/', 'Parquet', 'arr Array(Nullable(Date))'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT d, arr FROM icebergLocal('${ICE}29/', 'Parquet', 'd Date, arr Array(Nullable(Date))') SETTINGS date_time_overflow_behavior = 'saturate';
SELECT '-- iceberg: the same for a partition value, which this filter takes from the manifest';
CREATE TABLE ice30 (d Date32, s String) ENGINE = IcebergLocal('${ICE}30/', 'Parquet') PARTITION BY d;
INSERT INTO ice30 VALUES ('2200-01-01', 'a');
SELECT s FROM icebergLocal('${ICE}30/', 'Parquet', 'd Date, s String') PREWHERE d = '2149-06-06' SETTINGS parallel_replicas_for_cluster_engines = 0; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
SELECT s FROM icebergLocal('${ICE}30/', 'Parquet', 'd Date, s String') PREWHERE d = '2149-06-06' SETTINGS date_time_overflow_behavior = 'saturate', parallel_replicas_for_cluster_engines = 0;
SELECT s FROM icebergLocal('${ICE}30/', 'Parquet', 'd Date32, s String') PREWHERE d = '2200-01-01' SETTINGS parallel_replicas_for_cluster_engines = 0;
SELECT '-- iceberg: a date clamped to a DateTime64 is the same midnight in a file, in a partition value and after a schema change';
CREATE TABLE ice31 (d Date32, arr Array(Nullable(Date32))) ENGINE = IcebergLocal('${ICE}31/', 'Parquet') PARTITION BY d;
INSERT INTO ice31 VALUES ('2299-01-01', ['2024-01-02', NULL, '2299-01-01']);
SELECT d, arr FROM icebergLocal('${ICE}31/', 'Parquet', 'd DateTime64(9, \'UTC\'), arr Array(Nullable(DateTime64(9, \'UTC\')))') PREWHERE d = '2262-04-11 00:00:00' SETTINGS date_time_overflow_behavior = 'saturate', parallel_replicas_for_cluster_engines = 0;
ALTER TABLE ice31 ADD COLUMN extra Nullable(String);
SELECT d, arr FROM icebergLocal('${ICE}31/', 'Parquet', 'd DateTime64(9, \'UTC\'), arr Array(Nullable(DateTime64(9, \'UTC\')))') PREWHERE d = '2262-04-11 00:00:00' SETTINGS date_time_overflow_behavior = 'saturate', parallel_replicas_for_cluster_engines = 0;
SQL

# Withholding manifest pruning is invisible in the values, so the only oracle for keeping it is the
# counter. This declaration differs from the metadata in nullability alone, which cannot reorder the
# values a bound is compared against, so the second file must still be pruned. Its own query id.
QID_PRUNE="04749-prune-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_PRUNE}" -q "SELECT count() FROM icebergLocal('${ICE}22/', 'Parquet', 'id Nullable(Int64), data String') WHERE id < 4" > /dev/null

# Low cardinality is the other wrapper that cannot reorder values, and each pruning site decides about
# it separately, so each one needs its own query. This is the manifest site. The declaration is rejected
# outright without allow_suspicious_low_cardinality_types.
QID_LCPRUNE="04749-lcprune-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_LCPRUNE}" -q "SELECT count() FROM icebergLocal('${ICE}22/', 'Parquet', 'id LowCardinality(Int64), data String') WHERE id < 4 SETTINGS allow_suspicious_low_cardinality_types = 1" > /dev/null

# Same for the reader's own row-group pruning on a schema-evolved file, which is likewise invisible in
# the values: this read declares no structure, so a legal Iceberg promotion must not cost it. Manifest
# pruning is off so that the file reaches the reader at all, and it is the reader's counter that
# answers. Its own query id.
QID_RGPRUNE="04749-rgprune-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_RGPRUNE}" -q "SELECT count() FROM icebergLocal('${ICE}24/', 'Parquet') WHERE id > 4 SETTINGS use_iceberg_partition_pruning = 0, input_format_parquet_filter_push_down = 1" > /dev/null

# The declared type is what the query above leaves untested: this one declares the evolved file's own
# column as Nullable(Int64) over the metadata's Int64. Nullability cannot reorder the values a bound is
# compared against, so the reader's row-group pruning has to survive a difference in it alone, and only
# the counter says whether it did. The bound excludes the single group entirely, and manifest pruning is
# off so the file reaches the reader rather than being discarded before it. Its own query id.
QID_WRAPPRUNE="04749-wrapprune-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_WRAPPRUNE}" -q "SELECT count() FROM icebergLocal('${ICE}23/', 'Parquet', 'id Nullable(Int64), data String, extra Nullable(String)') WHERE id < 5 SETTINGS use_iceberg_partition_pruning = 0, input_format_parquet_filter_push_down = 1" > /dev/null

# The reader site's own decision about low cardinality, which is separate from the manifest site's.
QID_LCWRAPPRUNE="04749-lcwrapprune-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_LCWRAPPRUNE}" -q "SELECT count() FROM icebergLocal('${ICE}23/', 'Parquet', 'id LowCardinality(Int64), data String, extra Nullable(String)') WHERE id < 5 SETTINGS use_iceberg_partition_pruning = 0, input_format_parquet_filter_push_down = 1, allow_suspicious_low_cardinality_types = 1" > /dev/null

# The paimon partition key is typed by its metadata, so the same nullability-only difference must not
# cost it its pruning either. Withholding is invisible in the values, and the count to compare against
# is the same read with pruning off rather than a constant, so this takes a pair of query ids. Both
# counts were measured to be the single value 1 and 10 across max_threads 1..16 and three block sizes.
QID_PPRUNE="04749-pprune-${CLICKHOUSE_DATABASE}"
QID_PPRUNEOFF="04749-ppruneoff-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_PPRUNE}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn Nullable(Int64)') WHERE f_bigint_nn < 2 SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0" > /dev/null
${CH} --query_id="${QID_PPRUNEOFF}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn Nullable(Int64)') WHERE f_bigint_nn < 2 SETTINGS use_paimon_partition_pruning = 0, parallel_replicas_for_cluster_engines = 0" > /dev/null

# The paimon site's own decision about low cardinality, the third of the three. Same relative oracle.
QID_LCPPRUNE="04749-lcpprune-${CLICKHOUSE_DATABASE}"
QID_LCPPRUNEOFF="04749-lcppruneoff-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_LCPPRUNE}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn LowCardinality(Int64)') WHERE f_bigint_nn < 2 SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0, allow_suspicious_low_cardinality_types = 1" > /dev/null
${CH} --query_id="${QID_LCPPRUNEOFF}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn LowCardinality(Int64)') WHERE f_bigint_nn < 2 SETTINGS use_paimon_partition_pruning = 0, parallel_replicas_for_cluster_engines = 0, allow_suspicious_low_cardinality_types = 1" > /dev/null

# A column outside the partition keys is not part of the key the bounds are compared against, so
# retyping one cannot mis-prune and must not cost the partition key its pruning. The filter has to name
# both, or the retyped column never reaches the filter's required columns and the query reads the same
# either way. Its own pair of query ids.
QID_PPRUNENK="04749-pprunenk-${CLICKHOUSE_DATABASE}"
QID_PPRUNENKOFF="04749-pprunenkoff-${CLICKHOUSE_DATABASE}"
${CH} --query_id="${QID_PPRUNENK}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn Int64, f_int String') WHERE f_bigint_nn < 2 AND f_int < '5' SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0" > /dev/null
${CH} --query_id="${QID_PPRUNENKOFF}" -q "SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn Int64, f_int String') WHERE f_bigint_nn < 2 AND f_int < '5' SETTINGS use_paimon_partition_pruning = 0, parallel_replicas_for_cluster_engines = 0" > /dev/null
batch <<SQL
SELECT '-- iceberg: a declaration differing only in nullability still prunes manifest entries';
SYSTEM FLUSH LOGS query_log;
-- Every query_log lookup below is scoped to this run's database as well as to its query id,
-- because a query id is only unique within a run.
SELECT max(ProfileEvents['IcebergMinMaxIndexPrunedFiles']) > 0 FROM system.query_log WHERE query_id = '${QID_PRUNE}' AND type = 'QueryFinish' AND current_database = currentDatabase();
SELECT '-- iceberg: a declaration differing only in low cardinality still prunes manifest entries';
SELECT max(ProfileEvents['IcebergMinMaxIndexPrunedFiles']) > 0 FROM system.query_log WHERE query_id = '${QID_LCPRUNE}' AND type = 'QueryFinish' AND current_database = currentDatabase();
SELECT '-- iceberg: an undeclared read of a promoted column still prunes row groups';
-- Row-group pruning is counted where the reader runs, which is the secondary query whenever the
-- cluster rewrite wraps the table function, and a secondary query logs current_database as the
-- default one rather than the initiator's, so these three are scoped to the initial query id and
-- admit a row that is not the initial one. The manifest counters above are emitted while the
-- initiator lists files and stay on its own row.
SELECT max(ProfileEvents['ParquetPrunedRowGroups']) > 0 FROM system.query_log WHERE initial_query_id = '${QID_RGPRUNE}' AND type = 'QueryFinish'
  AND (current_database = currentDatabase() OR is_initial_query = 0);
SELECT '-- iceberg: a declaration differing only in nullability still prunes row groups';
SELECT max(ProfileEvents['ParquetPrunedRowGroups']) > 0 FROM system.query_log WHERE initial_query_id = '${QID_WRAPPRUNE}' AND type = 'QueryFinish'
  AND (current_database = currentDatabase() OR is_initial_query = 0);
SELECT '-- iceberg: a declaration differing only in low cardinality still prunes row groups';
SELECT max(ProfileEvents['ParquetPrunedRowGroups']) > 0 FROM system.query_log WHERE initial_query_id = '${QID_LCWRAPPRUNE}' AND type = 'QueryFinish'
  AND (current_database = currentDatabase() OR is_initial_query = 0);
SELECT '-- paimon: a declaration differing only in nullability still prunes partitions';
-- Each of the three queries below requires both reads to be present: max() over no rows is 0, not
-- NULL, so a pruning query that failed would compare as 0 and satisfy the inequality on its own.
SELECT countIf(query_id = '${QID_PPRUNE}') > 0 AND countIf(query_id = '${QID_PPRUNEOFF}') > 0
   AND maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_PPRUNE}')
     < maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_PPRUNEOFF}')
FROM system.query_log WHERE query_id IN ('${QID_PPRUNE}', '${QID_PPRUNEOFF}')
  AND type = 'QueryFinish' AND current_database = currentDatabase();
SELECT '-- paimon: a declaration differing only in low cardinality still prunes partitions';
SELECT countIf(query_id = '${QID_LCPPRUNE}') > 0 AND countIf(query_id = '${QID_LCPPRUNEOFF}') > 0
   AND maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_LCPPRUNE}')
     < maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_LCPPRUNEOFF}')
FROM system.query_log WHERE query_id IN ('${QID_LCPPRUNE}', '${QID_LCPPRUNEOFF}')
  AND type = 'QueryFinish' AND current_database = currentDatabase();
SELECT '-- paimon: retyping a column outside the partition keys still prunes partitions';
SELECT countIf(query_id = '${QID_PPRUNENK}') > 0 AND countIf(query_id = '${QID_PPRUNENKOFF}') > 0
   AND maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_PPRUNENK}')
     < maxIf(ProfileEvents['EngineFileLikeReadFiles'], query_id = '${QID_PPRUNENKOFF}')
FROM system.query_log WHERE query_id IN ('${QID_PPRUNENK}', '${QID_PPRUNENKOFF}')
  AND type = 'QueryFinish' AND current_database = currentDatabase();

SELECT '-- paimon: a retyped partition key is not pruned against the metadata-typed partition key';
-- The declared String puts 1000 below '2' while the metadata Int64 does not, so a partition dropped on
-- the metadata typing loses a matching row. Both settings and a metadata-typed oracle must agree, and
-- f_bigint_nn is one of this fixture's twenty partition keys.
SELECT groupArray(f_bigint_nn) FROM (SELECT f_bigint_nn FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn String') WHERE f_bigint_nn < '2' ORDER BY f_bigint_nn) SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0;
SELECT groupArray(f_bigint_nn) FROM (SELECT f_bigint_nn FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn String') WHERE f_bigint_nn < '2' ORDER BY f_bigint_nn) SETTINGS use_paimon_partition_pruning = 0, parallel_replicas_for_cluster_engines = 0;
SELECT groupArray(s) FROM (SELECT toString(f_bigint_nn) AS s FROM paimonLocal('${PAIMONP}') WHERE toString(f_bigint_nn) < '2' ORDER BY s);
SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn String') WHERE indexHint(f_bigint_nn < '2') SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0;
SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_bigint_nn Int64') WHERE indexHint(f_bigint_nn < 2) SETTINGS use_paimon_partition_pruning = 1, parallel_replicas_for_cluster_engines = 0;

SELECT '-- paimon: a nullable partition key declared non-nullable is not pruned against the metadata NULL';
-- The five rows in this fixture's NULL partition read as the declared type's default, which the partition
-- bound compares as positive infinity, so a partition dropped on the metadata typing loses all five. Both
-- settings and an unfiltered oracle over the same declaration must agree, and f_date is nullable here
-- while the twenty _nn keys are not.
SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_date Date') WHERE f_date = toDate('1970-01-01') SETTINGS use_paimon_partition_pruning = 1, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT count() FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_date Date') WHERE f_date = toDate('1970-01-01') SETTINGS use_paimon_partition_pruning = 0, input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT countIf(f_date = toDate('1970-01-01')) FROM paimonLocal('${PAIMONP}', 'Parquet', 'f_date Date') SETTINGS input_format_null_as_default = 1, parallel_replicas_for_cluster_engines = 0;
SELECT '-- paimon: names are matched in any case also in a file written before a schema change';
SELECT count(), sum(F_INT) FROM paimonLocal('${PAIMONP}', 'Parquet', 'F_INT Nullable(Int32)') SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT count(), sum(F_INT) FROM paimonLocal('${PAIMONP}_renamed', 'Parquet', 'F_INT Nullable(Int32)') SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT count(), sum(F_INT), sum(f_int) FROM paimonLocal('${PAIMONP}', 'Parquet', 'F_INT Nullable(Int32), f_int Nullable(Int32)') SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT count(), sum(F_INT), sum(f_int) FROM paimonLocal('${PAIMONP}_renamed', 'Parquet', 'F_INT Nullable(Int32), f_int Nullable(Int32)') SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
DROP TABLE ice13, ice15, ice22, ice23, ice24, ice27, ice28, ice29, ice30, ice31;
SQL

# The manifest has identity partition values for the integer field `address.geo.code`, which the file of row 7 does not
# store. The table location is relative, so the queries run from the directory that has this path.
MIXED=data/persistent/partition_values_missing_edge_cases/default/mixed
DECLARED="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address Tuple(country Nullable(String), city Nullable(String), geo Tuple(code Nullable(String), label Nullable(String)))', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
ADDRESS="Nullable(Tuple(country Nullable(String), city LowCardinality(Nullable(String)), geo Nullable(Tuple(code Nullable(Int64), label Nullable(String)))))"
NULLABLE="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address ${ADDRESS}', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
INNER_NULLABLE="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address Tuple(country Nullable(String), city Nullable(String), geo Nullable(Tuple(code Nullable(Int64), label Nullable(String))))', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
STRICT="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address Nullable(Tuple(country String, geo Tuple(code Int32)))', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
STRICT_PRESENT="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address Tuple(country String, city Nullable(String))', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
STRICT_ABSENT="icebergLocal('${MIXED}', 'Parquet', 'id Int64, address Tuple(country String, geo Tuple(code Int32))', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
cd "${CUR_DIR}/data_iceberg/duckdb" && ${CLICKHOUSE_LOCAL} -q "
SELECT '-- iceberg: a partition value of a struct field is converted to the declared type of the field';
SELECT id, address.geo.code, address.geo FROM ${DECLARED} WHERE id IN (4, 5, 7) ORDER BY id;
SELECT id FROM ${DECLARED} WHERE address.geo.code < '9' AND id = 7 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM ${DECLARED} WHERE address.geo.code < '9' AND id = 7 SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT '-- iceberg: a partition value reaches a field of a struct declared Nullable, unless the struct is NULL';
SELECT id, address, address.country, address.geo FROM ${NULLABLE} WHERE _file IN ('missing-struct.parquet', 'missing-null-struct.parquet') ORDER BY id;
SELECT id FROM ${NULLABLE} PREWHERE tupleElement(assumeNotNull(address), 'country') = 'fr' WHERE _file = 'missing-struct.parquet';
SELECT id FROM ${NULLABLE} PREWHERE toString(tuple(address)) = '(NULL)' WHERE _file = 'missing-null-struct.parquet';
SELECT id, address FROM ${INNER_NULLABLE} WHERE _file = 'missing-inner-struct.parquet';
SELECT '-- iceberg: a NULL partition value is rejected by a non-nullable field only if the struct is not NULL';
SET input_format_null_as_default = 0;
SELECT id, address FROM ${STRICT} WHERE _file = 'missing-null-struct.parquet';
SELECT id FROM ${STRICT} PREWHERE toString(tuple(address)) = '(NULL)' WHERE _file = 'missing-null-struct.parquet';
SELECT id, address FROM ${STRICT_PRESENT} WHERE _file = 'missing-null.parquet'; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT '-- iceberg: a partition value reaches a non-nullable field of a struct that the file does not have';
SELECT id, address FROM ${STRICT_ABSENT} WHERE _file IN ('missing-struct.parquet', 'missing-inner-struct.parquet') ORDER BY id;
SELECT id FROM ${STRICT_ABSENT} PREWHERE toString(address) = '(\\'fr\\',(84))' WHERE _file = 'missing-struct.parquet';
"

# The default of a field that the file does not have. ClickHouse does not add such a field, so it goes into the metadata here.
mkdir -p "${ICE}_defaults" && cd "${ICE}_defaults" || exit 1
for format in Parquet ORC Avro; do
    echo "SET allow_experimental_insert_into_iceberg = 1;
        CREATE TABLE t_${format} (id Int32) ENGINE = IcebergLocal('${format}/', '${format}');
        INSERT INTO t_${format} VALUES (1);"
done | ${CLICKHOUSE_LOCAL} -n
python3 - <<'PY'
import json
for data_format in ("Parquet", "ORC", "Avro"):
    path = f"{data_format}/metadata/v2.metadata.json"
    with open(path) as f:
        metadata = json.load(f)
    def field(field_id, name, field_type, **default):
        return {"id": field_id, "name": name, "required": False, "type": field_type, **default}
    struct = {"type": "struct", "fields": [field(6, "d", "date", **{"initial-default": "2020-03-04"}), field(7, "n", "string")]}
    metadata["schemas"][0]["fields"] += [
        field(2, "d", "date", **{"initial-default": "2020-03-04"}),
        field(3, "far", "date", **{"initial-default": "2200-01-01"}),
        field(4, "ts", "timestamp", **{"initial-default": "2020-03-04T05:06:07.123456"}),
        field(5, "s", struct, **{"initial-default": {}}),
    ]
    metadata.update({"format-version": 3, "last-column-id": 7, "next-row-id": 1})
    with open(path, "w") as f:
        json.dump(metadata, f)
PY
echo "-- iceberg: the default of a field that the file does not have is converted from its lake type to the declared type"
{ for format in Parquet ORC Avro; do
    DEFAULTS="icebergLocal('${format}/', '${format}', 'id Int32, d String, far Date, ts DateTime(\'UTC\'), s Tuple(d DateTime64(3, \'UTC\'), n String)')"
    echo "SELECT '${format}', d, ts, s FROM ${DEFAULTS};
        SELECT count() FROM ${DEFAULTS} WHERE d = '2020-03-04' AND s.d = '2020-03-04 00:00:00';
        SELECT far FROM ${DEFAULTS}; -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
        SELECT far FROM ${DEFAULTS} SETTINGS date_time_overflow_behavior = 'saturate';"
done
echo "SELECT s FROM icebergLocal('ORC/', 'ORC', 's Tuple(N String, D String)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;"
} | ${CLICKHOUSE_LOCAL} -n --input_format_null_as_default 0 --session_timezone UTC
echo "-- iceberg: equal values stay equal under the declared types if one file is written before a schema change and one after it"
{ for format in Parquet ORC Avro; do
    TWICE="icebergLocal('twice_${format}/', '${format}', 'd String, ts String, t DateTime(\'UTC\'), arr Array(String), st Tuple(ts String)')"
    ROW="'2020-03-04', '2020-03-04 05:06:07.123456', '2020-03-04 05:06:07.123456', ['2020-03-04 05:06:07.123456'], tuple('2020-03-04 05:06:07.123456')"
    echo "SET allow_experimental_insert_into_iceberg = 1;
        CREATE TABLE twice_${format} (d Date32, ts DateTime64(6), t DateTime64(6), arr Array(DateTime64(6)), st Tuple(ts DateTime64(6))) ENGINE = IcebergLocal('twice_${format}/', '${format}');
        INSERT INTO twice_${format} VALUES (${ROW});
        ALTER TABLE twice_${format} ADD COLUMN extra Nullable(String);
        INSERT INTO twice_${format} (d, ts, t, arr, st) VALUES (${ROW});
        SELECT DISTINCT '${format}', d, ts, t, arr, st FROM ${TWICE};
        SELECT count() FROM ${TWICE} WHERE d = '2020-03-04' AND ts = '2020-03-04 05:06:07.123456' AND st.ts = ts;"
done
echo "SELECT '-- iceberg: an element with the same name is preferred to one in another case';
    CREATE TABLE cases (st Tuple(C String, c Int32)) ENGINE = IcebergLocal('cases/', 'ORC');
    INSERT INTO cases VALUES (('upper', 42));
    SELECT st FROM icebergLocal('cases/', 'ORC', 'st Tuple(c String)') SETTINGS input_format_orc_case_insensitive_column_matching = 1;"
} | ${CLICKHOUSE_LOCAL} -n --session_timezone UTC
cd "${CUR_DIR}" || exit 1
rm -rf "${PAIMONP}" "${PAIMONP}_renamed" "${NEST}" "${ICE}13" "${ICE}15" "${ICE}22" "${ICE}23" "${ICE}24" "${ICE}27" "${ICE}28" "${ICE}29" "${ICE}30" "${ICE}31" "${ICE}_defaults"
