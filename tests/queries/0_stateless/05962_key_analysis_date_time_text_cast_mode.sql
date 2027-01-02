-- Index analysis must read date-time text with `cast_string_to_date_time_mode`, as the comparison does.
-- `pruned` goes through index analysis, `honest` reads every row.
-- Random settings limits: materialize_statistics_on_insert=(1, 1)

SET force_primary_key_reverse_order = 0;      -- for the Granules assertion
SET explain_query_plan_default = 'legacy';    -- for the Condition/Granules assertions
SET parallel_replicas_local_plan = 1;
SET session_timezone = 'UTC';
SET cast_string_to_date_time_mode = 'best_effort';

-- The comparison reads '20240102' as 2024-01-02, the basic parser as the Unix timestamp 20240102.
DROP TABLE IF EXISTS t_text_transform;
DROP TABLE IF EXISTS t_text_plain;
DROP TABLE IF EXISTS t_text_hash;
DROP TABLE IF EXISTS t_text_tuple;
DROP TABLE IF EXISTS t_text_array;
DROP TABLE IF EXISTS t_text_stats;
DROP TABLE IF EXISTS t_text_named;
DROP TABLE IF EXISTS t_text_nested_named;
DROP TABLE IF EXISTS t_text_map_named;
DROP TABLE IF EXISTS t_text_utc;
DROP TABLE IF EXISTS t_text_partition;
DROP TABLE IF EXISTS t_text_skip;

CREATE TABLE t_text_transform (dt DateTime) ENGINE = MergeTree ORDER BY toYYYYMMDD(dt) SETTINGS index_granularity = 1;
CREATE TABLE t_text_plain (dt DateTime) ENGINE = MergeTree ORDER BY dt SETTINGS index_granularity = 1;
CREATE TABLE t_text_hash (dt DateTime) ENGINE = MergeTree ORDER BY cityHash64(dt) SETTINGS index_granularity = 1;
CREATE TABLE t_text_tuple (t Tuple(DateTime, UInt8)) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
CREATE TABLE t_text_array (a Array(DateTime)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
CREATE TABLE t_text_stats (id UInt32, dt DateTime STATISTICS(basic)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_text_named (t Tuple(a DateTime, b UInt32)) ENGINE = MergeTree ORDER BY cityHash64(t) SETTINGS index_granularity = 1;
CREATE TABLE t_text_nested_named (t Tuple(DateTime, Tuple(a UInt32, b UInt32))) ENGINE = MergeTree ORDER BY cityHash64(t) SETTINGS index_granularity = 1;
CREATE TABLE t_text_map_named (t Tuple(DateTime, Map(String, Tuple(a UInt32, b UInt32)))) ENGINE = MergeTree ORDER BY cityHash64(t) SETTINGS index_granularity = 1;
CREATE TABLE t_text_utc (dt DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY dt SETTINGS index_granularity = 1;
CREATE TABLE t_text_partition (dt DateTime) ENGINE = MergeTree PARTITION BY toDayOfMonth(dt) ORDER BY tuple();
CREATE TABLE t_text_skip (id UInt32, dt DateTime, INDEX idx dt TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_text_transform VALUES ('2024-01-02 00:00:00'), ('2024-02-01 00:00:00');
INSERT INTO t_text_plain SELECT * FROM t_text_transform;
INSERT INTO t_text_hash SELECT * FROM t_text_transform;
INSERT INTO t_text_tuple SELECT (dt, 1) FROM t_text_transform;
INSERT INTO t_text_array SELECT [dt] FROM t_text_transform;
INSERT INTO t_text_named SELECT CAST((dt, 1), 'Tuple(a DateTime, b UInt32)') FROM t_text_transform;
INSERT INTO t_text_nested_named SELECT (dt, CAST((1, 2), 'Tuple(a UInt32, b UInt32)')) FROM t_text_transform;
INSERT INTO t_text_map_named SELECT (dt, map('k', CAST((1, 2), 'Tuple(a UInt32, b UInt32)'))) FROM t_text_transform;
INSERT INTO t_text_utc SELECT dt FROM t_text_transform;
-- The part of the first day of a month spans the searched value, so only its partition value can prune it.
INSERT INTO t_text_partition VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00'), ('2024-02-01 00:00:00');
INSERT INTO t_text_skip SELECT toMonth(dt), dt FROM t_text_transform;
SYSTEM STOP MERGES t_text_stats;
INSERT INTO t_text_stats VALUES (1, '2024-01-02 00:00:00');
INSERT INTO t_text_stats VALUES (2, '2024-02-01 00:00:00');

SELECT '-- date-time text through a monotonic chain key';
SELECT (SELECT count() FROM t_text_transform WHERE dt = '20240102') AS pruned,
       (SELECT countIf(dt = '20240102') FROM t_text_transform) AS honest;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_text_transform WHERE dt = '20240102')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- date-time text on a plain key';
SELECT (SELECT count() FROM t_text_plain WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE dt != '20240102'), (SELECT countIf(dt != '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE dt > '20240102'), (SELECT countIf(dt > '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE '20240102' = dt), (SELECT countIf('20240102' = dt) FROM t_text_plain);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_plain WHERE dt = '20240102')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';
SELECT (SELECT count() FROM t_text_utc WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_utc);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_utc WHERE dt = '20240102')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- date-time text on a hashed key';
SELECT (SELECT count() FROM t_text_hash WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_hash);

SELECT '-- date-time text in a tuple, and a whole text read as a tuple or an array';
SELECT (SELECT count() FROM t_text_tuple WHERE t = ('20240102', 1)), (SELECT countIf(t = ('20240102', 1)) FROM t_text_tuple);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_tuple WHERE t = ('20240102', 1))
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';
SELECT (SELECT count() FROM t_text_tuple WHERE t = '(\'20240102\',1)'), (SELECT countIf(t = '(\'20240102\',1)') FROM t_text_tuple);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_tuple WHERE t = '(\'20240102\',1)')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';
SELECT (SELECT count() FROM t_text_array WHERE a = '[\'20240102\']'), (SELECT countIf(a = '[\'20240102\']') FROM t_text_array);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_array WHERE a = '[\'20240102\']')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- a tuple constant whose element names differ from the column''s';
SELECT (SELECT count() FROM t_text_named WHERE t = CAST(('2024-01-02 00:00:00', 1), 'Tuple(b String, a UInt32)')),
       (SELECT countIf(t = CAST(('2024-01-02 00:00:00', 1), 'Tuple(b String, a UInt32)')) FROM t_text_named);
SELECT (SELECT count() FROM t_text_nested_named WHERE t = ('20240102', CAST((1, 2), 'Tuple(b UInt32, a UInt32)'))),
       (SELECT countIf(t = ('20240102', CAST((1, 2), 'Tuple(b UInt32, a UInt32)'))) FROM t_text_nested_named);
SELECT (SELECT count() FROM t_text_map_named WHERE t = ('20240102', map('k', CAST((1, 2), 'Tuple(b UInt32, a UInt32)')))),
       (SELECT countIf(t = ('20240102', map('k', CAST((1, 2), 'Tuple(b UInt32, a UInt32)')))) FROM t_text_map_named);

SELECT '-- date-time text on a partition key';
SELECT (SELECT count() FROM t_text_partition WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_partition);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_partition WHERE dt = '20240102' SETTINGS use_statistics_for_part_pruning = 0)
WHERE trim(explain) IN ('Min-Max', 'Partition') OR trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'parts:%';

SELECT '-- date-time text on a minmax skip index, one granule at a time and in bulk';
SELECT (SELECT count() FROM t_text_skip WHERE dt = '20240102' SETTINGS use_minmax_index_bulk_filtering = 0),
       (SELECT countIf(dt = '20240102') FROM t_text_skip);
SELECT count() FROM t_text_skip WHERE dt = '20240102'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0,
         secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, minmax_index_bulk_filtering_min_granules = 0,
         log_comment = '05962_minmax_bulk';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['IndexBulkFilteringEvaluatedGranules'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05962_minmax_bulk' AND type = 'QueryFinish' AND is_initial_query
ORDER BY event_time_microseconds DESC LIMIT 1;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_skip WHERE dt = '20240102'
      SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_statistics_for_part_pruning = 0,
               secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, minmax_index_bulk_filtering_min_granules = 0)
WHERE trim(explain) ILIKE 'condition: (dt%' OR trim(explain) = 'Granules: 1/2';

SELECT '-- date-time text against statistics';
SELECT (SELECT count() FROM t_text_stats WHERE dt = '20240102'
        SETTINGS use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 0),
       (SELECT countIf(dt = '20240102') FROM t_text_stats);
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT * FROM t_text_stats WHERE dt = '20240102'
      SETTINGS use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 0)
WHERE trim(explain) IN ('Statistics', 'PrimaryKey') OR trim(explain) ILIKE 'parts:%';

SELECT '-- date-time text against Parquet row groups';
INSERT INTO FUNCTION file(currentDatabase() || '_05962.parquet', Parquet, 'dt DateTime')
SETTINGS output_format_parquet_row_group_size = 1, engine_file_truncate_on_insert = 1
VALUES ('2024-01-02 00:00:00'), ('2024-02-01 00:00:00');
SELECT (SELECT count() FROM file(currentDatabase() || '_05962.parquet', Parquet, 'dt DateTime') WHERE dt = '20240102'
        SETTINGS input_format_parquet_filter_push_down = 1),
       (SELECT countIf(dt = '20240102') FROM file(currentDatabase() || '_05962.parquet', Parquet, 'dt DateTime'));
SELECT count() FROM file(currentDatabase() || '_05962.parquet', Parquet, 'dt DateTime') WHERE dt = '20240102'
SETTINGS input_format_parquet_filter_push_down = 1, log_comment = '05962_parquet_row_groups';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ParquetPrunedRowGroups'], ProfileEvents['ParquetReadRowGroups']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05962_parquet_row_groups' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC LIMIT 1;

SELECT '-- the mode decides the reading';
SELECT dt FROM t_text_plain WHERE dt = '01/02/2024' SETTINGS cast_string_to_date_time_mode = 'best_effort';
SELECT dt FROM t_text_plain WHERE dt = '01/02/2024' SETTINGS cast_string_to_date_time_mode = 'best_effort_us';
SELECT (SELECT count() FROM t_text_plain WHERE dt = '20240102' SETTINGS cast_string_to_date_time_mode = 'basic'),
       (SELECT countIf(dt = '20240102') FROM t_text_plain SETTINGS cast_string_to_date_time_mode = 'basic');

DROP TABLE t_text_transform;
DROP TABLE t_text_plain;
DROP TABLE t_text_hash;
DROP TABLE t_text_tuple;
DROP TABLE t_text_array;
DROP TABLE t_text_stats;
DROP TABLE t_text_named;
DROP TABLE t_text_nested_named;
DROP TABLE t_text_map_named;
DROP TABLE t_text_utc;
DROP TABLE t_text_partition;
DROP TABLE t_text_skip;
