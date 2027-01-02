-- Tags: no-fasttest, no-parallel, use-rocksdb, no-parallel-replicas
-- Tag no-parallel: another test's SYSTEM CLEAR QUERY CONDITION CACHE would remove the entry the repeated query must hit.
-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- A filter on a column named like another column's qualified name (`__table1.k` next to `k`) must use that column in
-- primary key, partition, skip index, PREWHERE, row policy, query condition cache and storage key analysis.

DROP TABLE IF EXISTS t_dotted;
CREATE TABLE t_dotted (k UInt64, `__table1.k` UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_dotted SELECT number, 2000 - number FROM numbers(2000);
SELECT count(), sum(k) FROM t_dotted WHERE `__table1.k` IN (1, 2);
SELECT count(), sum(k) FROM t_dotted PREWHERE `__table1.k` IN (1, 2);
SELECT count(), sum(q.k) FROM t_dotted AS q WHERE q.`__table1.k` IN (1, 2);
-- The primary key is not used for `__table1.k`, and is still used for `k`.
SELECT count(), sum(k) FROM t_dotted WHERE `__table1.k` IN (1, 2) SETTINGS force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT count(), sum(k) FROM t_dotted WHERE k IN (1, 2) SETTINGS force_primary_key = 1;

DROP ROW POLICY IF EXISTS p_dotted ON t_dotted;
CREATE ROW POLICY p_dotted ON t_dotted USING `__table1.k` IN (1, 2) TO ALL;
SELECT count(), sum(k) FROM t_dotted;
DROP ROW POLICY p_dotted ON t_dotted;

DROP TABLE IF EXISTS t_part;
CREATE TABLE t_part (k UInt64, `__table1.k` UInt64) ENGINE = MergeTree PARTITION BY intDiv(k, 1000) ORDER BY tuple();
INSERT INTO t_part SELECT number, 2000 - number FROM numbers(2000);
SELECT count(), sum(k) FROM t_part WHERE `__table1.k` IN (1, 2);
-- The partition key is not used for `__table1.k`, and is still used for `k`.
SELECT count(), sum(k) FROM t_part WHERE `__table1.k` IN (1, 2) SETTINGS force_index_by_date = 1; -- { serverError INDEX_NOT_USED }
SELECT count(), sum(k) FROM t_part WHERE k IN (1, 2) SETTINGS force_index_by_date = 1;

DROP TABLE IF EXISTS t_skip;
CREATE TABLE t_skip (k UInt64, `__table1.k` UInt64, INDEX ik k TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128;
INSERT INTO t_skip SELECT number, 2000 - number FROM numbers(2000);
SELECT count(), sum(k) FROM t_skip WHERE `__table1.k` IN (1, 2);
-- The skip index is not used for `__table1.k`, and is still used for `k`.
SELECT count(), sum(k) FROM t_skip WHERE `__table1.k` IN (1, 2) SETTINGS force_data_skipping_indices = 'ik'; -- { serverError INDEX_NOT_USED }
SELECT count(), sum(k) FROM t_skip WHERE k IN (1, 2) SETTINGS force_data_skipping_indices = 'ik';

DROP TABLE IF EXISTS t_final;
CREATE TABLE t_final (k UInt64, `__table1.k` UInt64) ENGINE = ReplacingMergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_final SELECT number, 2000 - number FROM numbers(2000);
SELECT count(), sum(k) FROM t_final FINAL WHERE `__table1.k` IN (1, 2);

DROP TABLE IF EXISTS t_tuple;
CREATE TABLE t_tuple (k UInt64, `__table1` Tuple(k UInt64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_tuple SELECT number, tuple(2000 - number) FROM numbers(2000);
SELECT count(), sum(k) FROM t_tuple WHERE `__table1`.k IN (1, 2);

DROP TABLE IF EXISTS t_hint;
CREATE TABLE t_hint (k UInt64, `__table1.k` UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_hint SELECT number, 2000 - number FROM numbers(2000);
-- `indexHint(k ...)` still prunes by `k`, also when `__table1.k` is read.
SELECT sum(k), sum(`__table1.k`) FROM t_hint WHERE indexHint(k IN (1, 2));
SELECT sum(k) FROM t_hint WHERE indexHint(k IN (1, 2));
-- In PREWHERE a hint uses the column names of the table: no pruning for `__table1.k`, and still pruning by `k`.
SELECT sum(k), sum(`__table1.k`) FROM t_hint PREWHERE indexHint(`__table1.k` IN (1, 2));
SELECT sum(k), sum(`__table1.k`) FROM t_hint PREWHERE indexHint(k IN (1, 2));

DROP TABLE IF EXISTS t_chain;
CREATE TABLE t_chain (k UInt64, `__table1.k` UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_chain SELECT number, 2000 - number, 2 FROM numbers(2000);
-- The comparison chain implies `__table1.k < 3`, which must not prune by `k`.
SELECT count(), sum(k) FROM t_chain WHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1;
SELECT count(), sum(k) FROM t_chain WHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 0;
SELECT count(), sum(k) FROM t_chain WHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT count(), sum(k) FROM t_chain PREWHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1;
SELECT count(), sum(k) FROM t_chain PREWHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
-- The implied `k < 3` still prunes by `k`, in WHERE and in PREWHERE.
SELECT count(), sum(k) FROM t_chain WHERE k < v AND v < 3 AND `__table1.k` > 0 SETTINGS optimize_and_compare_chain = 1, force_primary_key = 1;
SELECT count(), sum(k) FROM t_chain PREWHERE k < v AND v < 3 AND `__table1.k` > 0 SETTINGS optimize_and_compare_chain = 1, force_primary_key = 1;

DROP TABLE IF EXISTS t_rocksdb;
CREATE TABLE t_rocksdb (k UInt64, `__table1.k` UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO t_rocksdb SELECT number, 2000 - number FROM numbers(2000);
SELECT count(), sum(k) FROM t_rocksdb WHERE `__table1.k` IN (1, 2);
-- A full scan for `__table1.k`, a key lookup for `k`.
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT count(), sum(k) FROM t_rocksdb WHERE `__table1.k` IN (1, 2)) WHERE explain LIKE '%ReadType%';
SELECT trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT count(), sum(k) FROM t_rocksdb WHERE k IN (1, 2)) WHERE explain LIKE '%ReadType%';

DROP TABLE IF EXISTS t_qcc;
CREATE TABLE t_qcc (k UInt64, `__table1.k` UInt64, pad String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_qcc SELECT number, 20000 - number, repeat('x', 16) FROM numbers(20000) SETTINGS max_insert_threads = 1;
-- A filter on `__table1.k` must not write a query condition cache entry that a later filter on `k` reads.
SELECT count(), sum(k) FROM t_qcc WHERE `__table1.k` IN (1, 2) SETTINGS use_query_condition_cache = 1, max_block_size = 128, max_threads = 1, optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0 FORMAT Null;
-- The same query again finds that entry, so the cache is in use.
SELECT count(), sum(k) FROM t_qcc WHERE `__table1.k` IN (1, 2) SETTINGS use_query_condition_cache = 1, max_block_size = 128, max_threads = 1, optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0, log_comment = '05316_qcc_writer_again' FORMAT Null;
-- The filter on `k` looks the cache up and finds no entry.
SELECT count(), sum(k) FROM t_qcc WHERE k IN (1, 2) SETTINGS use_query_condition_cache = 1, max_block_size = 128, max_threads = 1, optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0, log_comment = '05316_qcc_reader';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0, ProfileEvents['QueryConditionCacheMisses'] > 0 FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05316_qcc_writer_again', '05316_qcc_reader') ORDER BY log_comment;

-- An ALIAS column `__table1.k`: the comparison chain derives a hint on it in PREWHERE, a row policy and an additional table filter,
-- where the ALIAS column is replaced with its expression, and a hint on it must use the expression, not the column `k`.
DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (k UInt64, v UInt64, `__table1.k` UInt64 ALIAS 2000 - k) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_alias (k, v) SELECT number, 2 FROM numbers(2000);
SELECT count(), sum(k) FROM t_alias PREWHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1;
SELECT count(), sum(k) FROM t_alias PREWHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 0;
SELECT count(), sum(k) FROM t_alias WHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1;
SELECT count(), sum(k) FROM t_alias SETTINGS optimize_and_compare_chain = 1, additional_table_filters = {'t_alias': '`__table1.k` < v AND v < 3'};
SELECT count(), sum(k) FROM t_alias SETTINGS optimize_and_compare_chain = 0, additional_table_filters = {'t_alias': '`__table1.k` < v AND v < 3'};
SELECT count(), sum(k) FROM t_alias WHERE indexHint(`__table1.k` = 1999) AND k = 1;
-- The primary key is used with the ALIAS expression.
SELECT count(), sum(k) FROM t_alias PREWHERE `__table1.k` < v AND v < 3 SETTINGS optimize_and_compare_chain = 1, force_primary_key = 1;
DROP ROW POLICY IF EXISTS p_alias ON t_alias;
CREATE ROW POLICY p_alias ON t_alias USING `__table1.k` < v AND v < 3 TO ALL;
SELECT count(), sum(k) FROM t_alias SETTINGS optimize_and_compare_chain = 1;
SELECT count(), sum(k) FROM t_alias SETTINGS optimize_and_compare_chain = 0;
DROP ROW POLICY p_alias ON t_alias;

DROP TABLE t_dotted;
DROP TABLE t_part;
DROP TABLE t_skip;
DROP TABLE t_final;
DROP TABLE t_tuple;
DROP TABLE t_hint;
DROP TABLE t_chain;
DROP TABLE t_rocksdb;
DROP TABLE t_qcc;
DROP TABLE t_alias;
