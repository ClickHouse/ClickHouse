-- The numbers of distinct values from the metadata of the parts are estimated only for the columns whose statistics
-- the join reordering uses: the dictionary of a `LowCardinality` column that is only read is not read at planning.
-- See the setting `estimate_distinct_values_from_metadata`.

SET use_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
SET use_hash_table_stats_for_join_reordering = 0;
SET low_cardinality_max_dictionary_size = 8192;
SET low_cardinality_use_single_dictionary_for_part = 0;
SET estimate_distinct_values_from_metadata = 1;
SET use_uncompressed_cache = 0;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS d;

CREATE TABLE t (id UInt32, payload LowCardinality(String))
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;
CREATE TABLE d (id UInt32)
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = '', min_bytes_for_wide_part = 0;

INSERT INTO d SELECT number FROM numbers(100000);
INSERT INTO t SELECT number, toString(cityHash64(number) % 1000) FROM numbers(100000);

-- Load the primary indexes, so that the queries below read only what the estimation reads.
SELECT count() FROM t WHERE id = 0;
SELECT count() FROM d WHERE id = 0;

-- The join is on `id`: the dictionary of `payload` is not read.
SELECT count() > 0 FROM (EXPLAIN SELECT sum(length(t.payload)) FROM t JOIN d USING (id)) SETTINGS log_comment = '06506_unrelated';
-- The join is on `payload`: its dictionary gives the number of distinct values.
SELECT count() > 0 FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b ON a.payload = b.payload) SETTINGS log_comment = '06506_key';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['CompressedReadBufferBlocks'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06506_key', '06506_unrelated')
ORDER BY log_comment;

DROP TABLE t;
DROP TABLE d;
