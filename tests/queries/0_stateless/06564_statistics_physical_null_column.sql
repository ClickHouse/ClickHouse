-- Tags: no-fasttest
-- no-fasttest: 'countmin' sketches need a 3rd party library

-- The name `<col>.null` can belong to another column, or to a path of a JSON column. The statistics of `<col>` say nothing about it then.

SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1, min_marks_per_part_to_load_statistics = 0, max_insert_threads = 1;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_nullable;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_cleared;
DROP TABLE IF EXISTS t_prefix;

SELECT 'EXPLAIN WHATIF: 90% of the values of `s.null` are not 0, 10% of the values of `s` are NULL';
CREATE TABLE t_nullable (k UInt64, s Nullable(UInt8) STATISTICS(basic), `s.null` UInt8 STATISTICS(basic, countmin))
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '';
INSERT INTO t_nullable SELECT number, if(number % 10 = 0, NULL, 1), number % 10 != 0 FROM numbers(1000);
CREATE HYPOTHETICAL INDEX i ON t_nullable (`s.null`) TYPE minmax GRANULARITY 1;
SELECT trim(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t_nullable WHERE `s.null` != 0)
WHERE explain ILIKE '%row_selectivity%' OR explain ILIKE '%source%';
SELECT trim(explain) FROM (EXPLAIN WHATIF empirical = 0 SELECT * FROM t_nullable WHERE `s.null` = 0)
WHERE explain ILIKE '%row_selectivity%' OR explain ILIKE '%source%';

SELECT 'PREWHERE: `json.null` is a path of the JSON, which has no statistics';
CREATE TABLE t_json (k UInt64, json Nullable(JSON) STATISTICS(basic), c UInt8 STATISTICS(basic, countmin))
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000000, min_rows_for_wide_part = 1000000000000, auto_statistics_types = '';
INSERT INTO t_json SELECT number, if(number % 10 = 0, NULL, '{"null" : ' || toString(number % 5 != 0) || '}'), number % 4 FROM numbers(1000);
SELECT position(explain, 'json.null') > 0 AND position(explain, 'json.null') < position(explain, '__table1.c')
FROM (EXPLAIN actions = 1 SELECT k FROM t_json WHERE json.null = 0 AND c = 1)
WHERE explain ILIKE '%prewhere filter column%';

SELECT 'One of two parts does not have `d.null`: merged statistics per loaded part';
CREATE TABLE t_cleared (d Nullable(UInt8), `d.null` UInt8, c UInt8)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO t_cleared SELECT number % 7, number % 3, number % 2 FROM numbers(1000);
ALTER TABLE t_cleared CLEAR COLUMN `d.null` SETTINGS mutations_sync = 2;
SYSTEM STOP MERGES t_cleared;
INSERT INTO t_cleared SELECT number % 7, number % 3, number % 2 FROM numbers(1000);
SELECT count() FROM t_cleared WHERE `d.null` != 0 AND c = 1 SETTINGS log_comment = '06564_cleared_column';
SYSTEM FLUSH LOGS query_log;
-- Only `c` of the first part, and `c` and `d.null` of the second one. A query can be planned more than once.
SELECT ProfileEvents['SelectivityEstimatorMergedStatistics'] / ProfileEvents['LoadedStatistics']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06564_cleared_column' AND type = 'QueryFinish' AND is_initial_query;

SELECT 'Part pruning: `a.b.null` is a path of the JSON `a`, not the null map of the column `a.b`';
CREATE TABLE t_prefix (id UInt64, a JSON, `a.b` LowCardinality(Nullable(String)) STATISTICS(basic))
ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
INSERT INTO t_prefix SELECT number, '{"b" : {"null" : ' || toString(number + 1) || '}}', 'x' FROM numbers(2);
SELECT id FROM t_prefix WHERE a.b.null != 0 ORDER BY id SETTINGS use_statistics_for_part_pruning = 1;
-- The same statistics do prune the part when the condition is on `a.b`.
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_prefix WHERE a.b IS NULL SETTINGS use_statistics_for_part_pruning = 1)
WHERE explain ILIKE '%Parts: 0/1%';

DROP TABLE t_nullable;
DROP TABLE t_json;
DROP TABLE t_cleared;
DROP TABLE t_prefix;
