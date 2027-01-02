-- Tags: no-parallel-replicas
-- no-parallel-replicas: the test reads the profile events of its queries from system.query_log.

-- Subcolumns of parts with another type of the column, read through a text index. Compared with the reads without the index
-- or after the parts were rewritten.

SET enable_analyzer = 1, optimize_functions_to_subcolumns = 1, mutations_sync = 0, alter_sync = 0;
SET allow_experimental_nullable_tuple_type = 1;

-- The fallback of a text index reads the column of the index like a read step. A Wide part in full storage keeps the type of
-- its column when the index is materialized: a lazy type hint read from the stored dynamic path, and one read from the whole
-- column.
DROP TABLE IF EXISTS t_text_index_hint;
DROP TABLE IF EXISTS t_text_index_whole;

CREATE TABLE t_text_index_hint (id UInt64, doc JSON) ENGINE = MergeTree PARTITION BY id < 1000 ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_text_index_hint SELECT number, if(number < 100, '{"a" : "actor003"}', '{"a" : "actor004"}') FROM numbers(200);
ALTER TABLE t_text_index_hint MODIFY COLUMN doc JSON(a String) SETTINGS enable_json_lazy_type_hints = 1;
ALTER TABLE t_text_index_hint ADD INDEX idx doc.a TYPE text(tokenizer = array) GRANULARITY 100000000;
INSERT INTO t_text_index_hint VALUES (1000, '{"a" : "actor003"}');
ALTER TABLE t_text_index_hint MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;

CREATE TABLE t_text_index_whole (id UInt64, doc JSON) ENGINE = MergeTree PARTITION BY id < 1000 ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_text_index_whole SELECT number, if(number < 100, '{"a" : "actor003"}', '{"a" : "actor004"}') FROM numbers(200);
ALTER TABLE t_text_index_whole MODIFY COLUMN doc JSON(a Dynamic) SETTINGS enable_json_lazy_type_hints = 1;
ALTER TABLE t_text_index_whole ADD INDEX idx doc.a.String TYPE text(tokenizer = array) GRANULARITY 100000000;
INSERT INTO t_text_index_whole VALUES (1000, '{"a" : "actor003"}');
ALTER TABLE t_text_index_whole MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;

SELECT 'text index stale parts', table, countIf(type = 'JSON') FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_text_index_hint', 't_text_index_whole') AND active AND column = 'doc' GROUP BY table ORDER BY table;

SELECT 'text index hint', count(), sum(id) FROM t_text_index_hint WHERE doc.a LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1, text_index_like_max_postings_to_read = 0,
    log_comment = '06218_text_index_hint';
SELECT 'text index hint', count(), sum(id) FROM t_text_index_hint WHERE doc.a LIKE '%actor003%' SETTINGS use_skip_indexes = 0;
SELECT 'text index whole', count(), sum(id) FROM t_text_index_whole WHERE doc.a.String LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1, text_index_like_max_postings_to_read = 0,
    log_comment = '06218_text_index_whole';
SELECT 'text index whole', count(), sum(id) FROM t_text_index_whole WHERE doc.a.String LIKE '%actor003%' SETTINGS use_skip_indexes = 0;

-- The pattern scan is bypassed, so the `LIKE` is evaluated by the fallback reader.
SYSTEM FLUSH LOGS query_log;
SELECT 'text index hint fallback', ProfileEvents['TextIndexDiscardPatternScan'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06218_text_index_hint';
SELECT 'text index whole fallback', ProfileEvents['TextIndexDiscardPatternScan'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06218_text_index_whole';

DROP TABLE t_text_index_hint;
DROP TABLE t_text_index_whole;

-- A killed `MODIFY COLUMN` leaves a part of the old type next to a part of the new type. The NULLs of the old part read as
-- the default of the column, with the direct read from the index as well.
DROP TABLE IF EXISTS t_text_index_killed;

CREATE TABLE t_text_index_killed (id UInt64, t Nullable(Tuple(a String)), INDEX idx t.a TYPE text(tokenizer = array) GRANULARITY 100000000)
ENGINE = MergeTree PARTITION BY id < 1000 ORDER BY id;
SYSTEM STOP MERGES t_text_index_killed;
INSERT INTO t_text_index_killed SELECT number, if(number < 50, NULL, tuple(if(number < 100, 'actor003', 'actor004'))) FROM numbers(200);
ALTER TABLE t_text_index_killed MODIFY COLUMN t Tuple(a String) DEFAULT tuple('actor003x');
KILL MUTATION WHERE database = currentDatabase() AND table = 't_text_index_killed' SYNC FORMAT Null;
INSERT INTO t_text_index_killed VALUES (1000, tuple('actor003'));

SELECT 'text index killed like', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1, text_index_like_max_postings_to_read = 0;
SELECT 'text index killed like scan', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1;
SELECT 'text index killed equals', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'text index killed equals default', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003x'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'text index killed like no index', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%' SETTINGS use_skip_indexes = 0;
SELECT 'text index killed equals no index', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003' SETTINGS use_skip_indexes = 0;
SELECT 'text index killed equals default no index', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003x' SETTINGS use_skip_indexes = 0;

SYSTEM START MERGES t_text_index_killed;
OPTIMIZE TABLE t_text_index_killed FINAL;

SELECT 'text index merged like', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1, text_index_like_max_postings_to_read = 0;
SELECT 'text index merged like scan', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1,
    use_text_index_like_evaluation_by_dictionary_scan = 1, text_index_like_min_pattern_length = 1;
SELECT 'text index merged equals', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'text index merged equals default', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003x'
SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1, query_plan_text_index_add_hint = 1;
SELECT 'text index merged like no index', count(), sum(id) FROM t_text_index_killed WHERE t.a LIKE '%actor003%' SETTINGS use_skip_indexes = 0;
SELECT 'text index merged equals no index', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003' SETTINGS use_skip_indexes = 0;
SELECT 'text index merged equals default no index', count(), sum(id) FROM t_text_index_killed WHERE t.a = 'actor003x' SETTINGS use_skip_indexes = 0;

DROP TABLE t_text_index_killed;
