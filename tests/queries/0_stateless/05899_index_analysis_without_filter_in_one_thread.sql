-- A read with nothing to search in the primary key analyzes the parts in the calling thread, also with a filter outside the key;
-- a filter on the key, on `_part_offset` or on the total offset, a top-K skip index or SAMPLE keeps the parallel analysis.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_threads_for_indexes = 0, max_streams_to_max_threads_ratio = 1, max_streams_for_merge_tree_reading = 0;

DROP TABLE IF EXISTS t_index_analysis_threads;
CREATE TABLE t_index_analysis_threads (k UInt64, v UInt64, INDEX k_minmax k TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY intHash32(k) SAMPLE BY intHash32(k)
    SETTINGS add_minmax_index_for_numeric_columns = 0; -- an implicit index on `v` would make `05899_filter` use the parallel analysis
SYSTEM STOP MERGES t_index_analysis_threads;
INSERT INTO t_index_analysis_threads SELECT number, number % 1000 FROM numbers(0, 10000);
INSERT INTO t_index_analysis_threads SELECT number, number % 1000 FROM numbers(10000, 10000);
INSERT INTO t_index_analysis_threads SELECT number, number % 1000 FROM numbers(20000, 10000);
INSERT INTO t_index_analysis_threads SELECT number, number % 1000 FROM numbers(30000, 10000);

SELECT sum(v) FROM t_index_analysis_threads SETTINGS log_comment = '05899_no_filter';
SELECT sum(v) FROM t_index_analysis_threads WHERE v > 0 SETTINGS log_comment = '05899_filter';
SELECT sum(v) FROM t_index_analysis_threads WHERE intHash32(k) < 2147483648 SETTINGS log_comment = '05899_key_filter';
SELECT count() > 0 FROM t_index_analysis_threads WHERE _part_offset < 100 SETTINGS log_comment = '05899_part_offset_filter';
SELECT count() > 0 FROM t_index_analysis_threads WHERE _part_offset + _part_starting_offset < 100 SETTINGS log_comment = '05899_total_offset_filter';
SELECT k FROM t_index_analysis_threads ORDER BY k LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, use_top_k_dynamic_filtering = 0, query_plan_max_limit_for_top_k_optimization = 1000, log_comment = '05899_top_k';
SELECT sum(v) FROM t_index_analysis_threads SAMPLE 1 / 2 SETTINGS log_comment = '05899_sample';

SYSTEM FLUSH LOGS query_log, text_log;

-- Whether the analysis of the primary key ran in more than one thread.
SELECT q.log_comment, max(toUInt64(extract(t.message, 'across (\\d+) threads'))) > 1
FROM system.query_log AS q INNER JOIN system.text_log AS t ON t.query_id = q.query_id
WHERE q.event_date >= yesterday() AND q.event_time >= now() - 600 AND q.current_database = currentDatabase() AND q.type = 'QueryFinish'
    AND q.log_comment IN ('05899_no_filter', '05899_filter', '05899_key_filter', '05899_part_offset_filter', '05899_total_offset_filter', '05899_top_k', '05899_sample')
    AND t.event_date >= yesterday() AND t.event_time >= now() - 600 AND t.message_format_string = 'PK index has dropped {}/{} granules, it took {}ms across {} threads.'
GROUP BY q.log_comment ORDER BY q.log_comment
SETTINGS max_rows_to_read = 0; -- system.text_log can be really big

DROP TABLE t_index_analysis_threads;
