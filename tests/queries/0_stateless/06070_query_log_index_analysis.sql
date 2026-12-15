-- The `index_analysis` column of `system.query_log`: one element per stage of the index analysis of a read: the primary
-- key, the skip indexes applied by the analysis and the ones applied while the data is read.

DROP TABLE IF EXISTS t_index_analysis_log;

CREATE TABLE t_index_analysis_log
(
    k UInt64,
    m UInt64,
    s UInt64,
    b String,
    INDEX m_minmax m TYPE minmax GRANULARITY 1,
    INDEX s_set s TYPE set(100) GRANULARITY 1,
    INDEX b_bloom b TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1000, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0, auto_statistics_types = '';

-- One part of 100 granules.
INSERT INTO t_index_analysis_log SELECT number, number, intDiv(number, 1000), toString(number) FROM numbers(100000);

SET log_index_analysis = 1, log_queries = 1, log_queries_min_type = 'QUERY_START', log_queries_min_query_duration_ms = 0;
SET use_query_condition_cache = 0, optimize_use_implicit_projections = 0, optimize_use_projections = 0, use_skip_indexes = 1;
SET max_rows_to_read = 0, force_primary_key = 0;
-- The stages of a read are logged by the server that reads.
SET enable_parallel_replicas = 0, make_distributed_plan = 0;

-- The bounds are inside a granule: on a part that was just written, the primary key may also keep the granule next to a bound.
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k < 20500 SETTINGS log_comment = 'ial_pk' FORMAT Null;
SELECT sum(length(b)) FROM t_index_analysis_log WHERE m >= 90000 SETTINGS log_comment = 'ial_minmax', use_skip_indexes_on_data_read = 0 FORMAT Null;
SELECT sum(length(b)) FROM t_index_analysis_log WHERE s IN (5, 6) SETTINGS log_comment = 'ial_set', use_skip_indexes_on_data_read = 0 FORMAT Null;
SELECT sum(length(b)) FROM t_index_analysis_log WHERE b = '12345' SETTINGS log_comment = 'ial_bloom', use_skip_indexes_on_data_read = 0 FORMAT Null;
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k >= 50500 AND s = 70 SETTINGS log_comment = 'ial_read_time', use_skip_indexes_on_data_read = 1 FORMAT Null;
-- No condition on any index: no stages.
SELECT sum(length(b)) FROM t_index_analysis_log SETTINGS log_comment = 'ial_no_condition' FORMAT Null;
-- Disabled.
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k < 20500 SETTINGS log_comment = 'ial_disabled', log_index_analysis = 0 FORMAT Null;
-- A query with secret arguments logs no conditions, only the numbers.
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k < 20500 AND m NOT IN (SELECT dummy + 1000000 FROM remote('127.0.0.1', system.one, 'default', '')) SETTINGS log_comment = 'ial_secret', use_skip_indexes_on_data_read = 0 FORMAT Null;
-- Nor does a query with credentials in its text, which `query` hides: the condition would show the password as a number.
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k = toUInt64(extract('https://alice:12345@example.com/', ':([0-9]+)@')) SETTINGS log_comment = 'ial_credentials' FORMAT Null;
-- A read under a row policy logs no conditions and no keys: the filter of the policy is not the query's.
DROP ROW POLICY IF EXISTS ial_policy ON t_index_analysis_log;
CREATE ROW POLICY ial_policy ON t_index_analysis_log USING k >= 1500 TO CURRENT_USER;
SELECT sum(length(b)) FROM t_index_analysis_log WHERE k < 20500 SETTINGS log_comment = 'ial_row_policy' FORMAT Null;
DROP ROW POLICY ial_policy ON t_index_analysis_log;
-- The reads of the body of a `SQL SECURITY DEFINER` view are not logged in the row of the query that reads the view.
CREATE VIEW v_index_analysis_log DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM t_index_analysis_log WHERE k < 20500;
SELECT sum(length(b)) FROM v_index_analysis_log SETTINGS log_comment = 'ial_definer_view' FORMAT Null;
-- A query that fails while it reads logs the analysis in its `ExceptionWhileProcessing` row.
SELECT throwIf(k = 15000) FROM t_index_analysis_log WHERE k < 20500 SETTINGS log_comment = 'ial_exception' FORMAT Null; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    i.position,
    i.type,
    i.index_name,
    i.index_kind,
    i.condition,
    i.used_keys,
    i.parts_before,
    i.parts_after,
    i.granules_before,
    -- a bloom filter may have false positives
    if(i.index_kind = 'bloom_filter', i.granules_after BETWEEN 1 AND 5, i.granules_after) AS granules_after,
    i.elapsed_us IS NOT NULL AS timed,
    i.database = currentDatabase() AND i.table = 't_index_analysis_log' AND i.plan_step > 0 AS identity
FROM system.query_log
ARRAY JOIN index_analysis AS i
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'ial_')
ORDER BY log_comment, i.plan_step, i.position
FORMAT TSVWithNames;

SELECT 'queries without stages';
SELECT log_comment
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'ial_')
    AND empty(index_analysis)
ORDER BY log_comment;

SELECT 'exception';
SELECT i.type, i.granules_before, i.granules_after
FROM system.query_log
ARRAY JOIN index_analysis AS i
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'ExceptionWhileProcessing' AND log_comment = 'ial_exception';

SELECT 'QueryStart rows have no stages';
SELECT countIf(notEmpty(index_analysis))
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryStart' AND startsWith(log_comment, 'ial_');

DROP VIEW v_index_analysis_log;
DROP TABLE t_index_analysis_log;
