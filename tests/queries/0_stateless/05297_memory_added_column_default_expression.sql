-- Tags: need-query-parameters

-- A column added to a Memory table by ALTER TABLE ... ADD COLUMN has its DEFAULT or MATERIALIZED expression
-- evaluated for the rows inserted before the ALTER, in reads, filters, row policies and mutations.

DROP TABLE IF EXISTS t_memory_add_default;
CREATE TABLE t_memory_add_default (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default VALUES (1), (2);
ALTER TABLE t_memory_add_default ADD COLUMN c UInt64 DEFAULT k * 2;
ALTER TABLE t_memory_add_default ADD COLUMN d UInt64 DEFAULT c + 1;
ALTER TABLE t_memory_add_default ADD COLUMN m UInt64 MATERIALIZED k + 100;
ALTER TABLE t_memory_add_default ADD COLUMN n Nullable(UInt64) DEFAULT k;
ALTER TABLE t_memory_add_default ADD COLUMN t Tuple(a UInt64, b String) DEFAULT (k * 10, 'x');
ALTER TABLE t_memory_add_default ADD COLUMN e UInt64;
INSERT INTO t_memory_add_default (k) VALUES (3);
ALTER TABLE t_memory_add_default ADD COLUMN x Nullable(UInt64);

SELECT 'read';
SELECT k, c, d, m, n, t, e FROM t_memory_add_default ORDER BY k;
SELECT 'the inputs of the expression are not read by the query';
SELECT c FROM t_memory_add_default ORDER BY c;
SELECT d FROM t_memory_add_default ORDER BY d;
SELECT t.a FROM t_memory_add_default ORDER BY t.a;
SELECT 'a subcolumn of a column without a default';
SELECT k, c, x, x.null FROM t_memory_add_default ORDER BY k;
SELECT 'filters';
SELECT k FROM t_memory_add_default WHERE c = 4;
SELECT k, c, t.b FROM t_memory_add_default PREWHERE k >= 2 ORDER BY k;
SELECT count() FROM t_memory_add_default WHERE m > 100;
SELECT 'row policies';
DROP ROW POLICY IF EXISTS policy_05297_c ON t_memory_add_default;
CREATE ROW POLICY policy_05297_c ON t_memory_add_default FOR SELECT USING c < 3 TO CURRENT_USER;
SELECT k FROM t_memory_add_default ORDER BY k;
DROP ROW POLICY policy_05297_c ON t_memory_add_default;
DROP ROW POLICY IF EXISTS policy_05297_k ON t_memory_add_default;
CREATE ROW POLICY policy_05297_k ON t_memory_add_default FOR SELECT USING k >= 2 TO CURRENT_USER;
SELECT k, c FROM t_memory_add_default ORDER BY k;
DROP ROW POLICY policy_05297_k ON t_memory_add_default;
SELECT 'mutation';
ALTER TABLE t_memory_add_default DELETE WHERE k = 1;
SELECT k, c, d FROM t_memory_add_default ORDER BY k;
DROP TABLE t_memory_add_default;

SELECT 'compress';
DROP TABLE IF EXISTS t_memory_add_default_compressed;
CREATE TABLE t_memory_add_default_compressed (k UInt64, s String) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO t_memory_add_default_compressed VALUES (1, 'a'), (2, 'b');
ALTER TABLE t_memory_add_default_compressed ADD COLUMN c String DEFAULT concat(s, toString(k));
SELECT k, c FROM t_memory_add_default_compressed ORDER BY k;
SELECT c FROM t_memory_add_default_compressed PREWHERE k = 2;
DROP TABLE t_memory_add_default_compressed;
DROP TABLE IF EXISTS t_memory_add_default_compressed_const;
CREATE TABLE t_memory_add_default_compressed_const (k UInt64) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO t_memory_add_default_compressed_const VALUES (1), (2);
ALTER TABLE t_memory_add_default_compressed_const ADD COLUMN c UInt64 DEFAULT 42;
SELECT c FROM t_memory_add_default_compressed_const ORDER BY c;
DROP TABLE t_memory_add_default_compressed_const;

SELECT 'a default reading subcolumns of stored columns';
DROP TABLE IF EXISTS t_memory_add_default_subcolumns;
CREATE TABLE t_memory_add_default_subcolumns (k UInt64, t Tuple(a UInt64, b String), x Nullable(UInt64)) ENGINE = Memory;
INSERT INTO t_memory_add_default_subcolumns VALUES (1, (5, 'q'), NULL), (2, (6, 'r'), 3);
ALTER TABLE t_memory_add_default_subcolumns ADD COLUMN c1 UInt64 DEFAULT t.a + k;
ALTER TABLE t_memory_add_default_subcolumns ADD COLUMN c2 UInt8 DEFAULT x.null;
SELECT k, c1, c2 FROM t_memory_add_default_subcolumns ORDER BY k;
DROP TABLE t_memory_add_default_subcolumns;

SELECT 'a default reading a subcolumn of an added column without a default';
DROP TABLE IF EXISTS t_memory_add_default_missing_input;
CREATE TABLE t_memory_add_default_missing_input (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_missing_input VALUES (1), (2);
ALTER TABLE t_memory_add_default_missing_input ADD COLUMN t Tuple(a UInt64);
ALTER TABLE t_memory_add_default_missing_input ADD COLUMN c UInt64 DEFAULT t.a + k;
SELECT k, t, c FROM t_memory_add_default_missing_input ORDER BY k;
SELECT k, c FROM t_memory_add_default_missing_input ORDER BY k;
SELECT t.a, c FROM t_memory_add_default_missing_input ORDER BY c;
DROP TABLE t_memory_add_default_missing_input;

SELECT 'a default reading added columns without a default that the query does not read';
DROP TABLE IF EXISTS t_memory_add_default_unread_input;
CREATE TABLE t_memory_add_default_unread_input (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_unread_input VALUES (1);
ALTER TABLE t_memory_add_default_unread_input ADD COLUMN e Enum8('a' = 1, 'b' = 2), ADD COLUMN x Nullable(UInt64);
ALTER TABLE t_memory_add_default_unread_input ADD COLUMN s String DEFAULT toString(e), ADD COLUMN u UInt8 DEFAULT x.null;
SELECT s, u FROM t_memory_add_default_unread_input;
SELECT s, u FROM t_memory_add_default_unread_input PREWHERE k = 1;
SELECT e, x, s, u FROM t_memory_add_default_unread_input;
DROP TABLE t_memory_add_default_unread_input;

SELECT 'Nested';
DROP TABLE IF EXISTS t_memory_add_default_nested;
CREATE TABLE t_memory_add_default_nested (k UInt64, n Nested(a UInt64)) ENGINE = Memory;
INSERT INTO t_memory_add_default_nested VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE t_memory_add_default_nested ADD COLUMN `n.b` Array(UInt64) DEFAULT arrayMap(x -> x * 100, `n.a`);
SELECT k, n.b FROM t_memory_add_default_nested ORDER BY k;
DROP TABLE t_memory_add_default_nested;

SELECT 'a default reading a Nested member added without a default';
DROP TABLE IF EXISTS t_memory_add_default_nested_input;
CREATE TABLE t_memory_add_default_nested_input (k UInt64, n Nested(a UInt64)) ENGINE = Memory;
INSERT INTO t_memory_add_default_nested_input VALUES (1, [10, 20]), (2, [30]);
ALTER TABLE t_memory_add_default_nested_input ADD COLUMN `n.b` Array(UInt64);
ALTER TABLE t_memory_add_default_nested_input ADD COLUMN c UInt64 DEFAULT length(n.b);
SELECT k, c FROM t_memory_add_default_nested_input ORDER BY k;
SELECT k, c, n.b FROM t_memory_add_default_nested_input ORDER BY k;
DROP TABLE t_memory_add_default_nested_input;

SELECT 'a default reading a Nested by its name';
DROP TABLE IF EXISTS t_memory_add_default_nested_prefix;
CREATE TABLE t_memory_add_default_nested_prefix (n Nested(a UInt64, b String)) ENGINE = Memory;
INSERT INTO t_memory_add_default_nested_prefix VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_memory_add_default_nested_prefix ADD COLUMN c UInt64 DEFAULT length(tupleNames(n[1]));
ALTER TABLE t_memory_add_default_nested_prefix ADD COLUMN s String DEFAULT arrayStringConcat(arrayMap(x -> concat(toString(x.a), x.b), n));
SELECT c FROM t_memory_add_default_nested_prefix;
SELECT n.a, c, s FROM t_memory_add_default_nested_prefix;
DROP TABLE t_memory_add_default_nested_prefix;
CREATE TABLE t_memory_add_default_nested_prefix (k UInt64, n Nested(a UInt64, b String)) ENGINE = Memory;
INSERT INTO t_memory_add_default_nested_prefix VALUES (1, [3, 4], ['x', 'y']);
ALTER TABLE t_memory_add_default_nested_prefix ADD COLUMN s String DEFAULT arrayStringConcat(arrayMap(x -> concat(toString(x.a), x.b), n));
SELECT s FROM t_memory_add_default_nested_prefix;
SELECT k, s FROM t_memory_add_default_nested_prefix PREWHERE k = 1;
DROP TABLE t_memory_add_default_nested_prefix;

SELECT 'only the rows that passed PREWHERE';
DROP TABLE IF EXISTS t_memory_add_default_div;
CREATE TABLE t_memory_add_default_div (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_div VALUES (0), (5);
ALTER TABLE t_memory_add_default_div ADD COLUMN q UInt64 DEFAULT intDiv(10, k);
SELECT q FROM t_memory_add_default_div PREWHERE k != 0;
DROP TABLE t_memory_add_default_div;

SELECT 'a stateful default starts over in every block';
DROP TABLE IF EXISTS t_memory_add_default_stateful;
CREATE TABLE t_memory_add_default_stateful (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_stateful VALUES (1), (2);
INSERT INTO t_memory_add_default_stateful VALUES (3), (4);
ALTER TABLE t_memory_add_default_stateful ADD COLUMN r UInt64 DEFAULT rowNumberInAllBlocks();
-- One reading thread, so both blocks are read one after the other by the same reader.
SELECT k, r FROM t_memory_add_default_stateful ORDER BY k SETTINGS max_threads = 1;
DROP TABLE t_memory_add_default_stateful;

SELECT 'a non-deterministic default has one value over the blocks with the same columns';
DROP TABLE IF EXISTS t_memory_add_default_now;
CREATE TABLE t_memory_add_default_now (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_now VALUES (1);
INSERT INTO t_memory_add_default_now VALUES (2);
INSERT INTO t_memory_add_default_now VALUES (3);
INSERT INTO t_memory_add_default_now VALUES (4);
INSERT INTO t_memory_add_default_now VALUES (5);
INSERT INTO t_memory_add_default_now VALUES (6);
INSERT INTO t_memory_add_default_now VALUES (7);
INSERT INTO t_memory_add_default_now VALUES (8);
ALTER TABLE t_memory_add_default_now ADD COLUMN n DateTime64(6) DEFAULT now64(6);
SELECT count(DISTINCT n), min(n) > '2020-01-01' FROM t_memory_add_default_now SETTINGS max_threads = 4;
DROP TABLE t_memory_add_default_now;

SELECT 'the query condition cache keeps no verdict over a default that changes between reads';
DROP TABLE IF EXISTS t_memory_add_default_qcc;
DROP DICTIONARY IF EXISTS d_memory_add_default_qcc;
DROP TABLE IF EXISTS t_memory_add_default_qcc_source;
CREATE TABLE t_memory_add_default_qcc_source (k UInt64, v UInt8) ENGINE = Memory;
INSERT INTO t_memory_add_default_qcc_source VALUES (0, 0);
CREATE DICTIONARY d_memory_add_default_qcc (k UInt64, v UInt8) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 't_memory_add_default_qcc_source' DB currentDatabase())) LIFETIME(0) LAYOUT(FLAT());
CREATE TABLE t_memory_add_default_qcc (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_qcc SELECT number FROM numbers(10000);
ALTER TABLE t_memory_add_default_qcc ADD COLUMN v UInt8 DEFAULT dictGet({CLICKHOUSE_DATABASE:String} || '.d_memory_add_default_qcc', 'v', 0);
SELECT count() FROM t_memory_add_default_qcc WHERE v = 1 SETTINGS use_query_condition_cache = 1, log_comment = '05297_qcc_1';
TRUNCATE TABLE t_memory_add_default_qcc_source;
INSERT INTO t_memory_add_default_qcc_source VALUES (0, 1);
SYSTEM RELOAD DICTIONARY d_memory_add_default_qcc;
SELECT count() FROM t_memory_add_default_qcc WHERE v = 1 SETTINGS use_query_condition_cache = 1, log_comment = '05297_qcc_2';
SELECT count(), sum(v) FROM t_memory_add_default_qcc WHERE k < 10 SETTINGS use_query_condition_cache = 1, log_comment = '05297_qcc_3';
SYSTEM FLUSH LOGS query_log;
-- The reads with a condition over `v` do not look the block up in the cache, the one with a condition over `k` does.
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0, ProfileEvents['QueryConditionCacheMisses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05297_qcc_1', '05297_qcc_2', '05297_qcc_3') AND event_date >= yesterday()
ORDER BY log_comment;
DROP TABLE t_memory_add_default_qcc;
DROP DICTIONARY d_memory_add_default_qcc;
DROP TABLE t_memory_add_default_qcc_source;

SELECT 'neither the top-K threshold nor the query condition cache skips rows before a default that depends on them';
SET max_threads = 1, optimize_move_to_prewhere = 0, query_plan_optimize_lazy_materialization = 0,
    use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000;
DROP TABLE IF EXISTS t_memory_add_default_row_set;
CREATE TABLE t_memory_add_default_row_set (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_row_set VALUES (100), (200), (300);
INSERT INTO t_memory_add_default_row_set SELECT [300, 400, 500][number % 3 + 1] FROM numbers(60) SETTINGS max_block_size = 3;
INSERT INTO t_memory_add_default_row_set VALUES (300), (100), (150);
ALTER TABLE t_memory_add_default_row_set ADD COLUMN r UInt64 DEFAULT rowNumberInBlock();
ALTER TABLE t_memory_add_default_row_set ADD COLUMN s UInt64 DEFAULT r * 10;
ALTER TABLE t_memory_add_default_row_set ADD COLUMN t Tuple(a UInt64) DEFAULT tuple(rowNumberInBlock());
ALTER TABLE t_memory_add_default_row_set ADD COLUMN c UInt64 DEFAULT t.a;
ALTER TABLE t_memory_add_default_row_set ADD COLUMN e Tuple(a UInt64) EPHEMERAL tuple(rowNumberInBlock());
ALTER TABLE t_memory_add_default_row_set ADD COLUMN ce UInt64 DEFAULT e.a;
SELECT count() FROM (EXPLAIN actions = 1 SELECT k FROM t_memory_add_default_row_set WHERE r = 1 ORDER BY k LIMIT 1 SETTINGS use_query_condition_cache = 0)
WHERE explain LIKE '%TopN filter column: k%';
SELECT k FROM t_memory_add_default_row_set WHERE r = 1 ORDER BY k LIMIT 1 SETTINGS use_query_condition_cache = 0;
SELECT k FROM t_memory_add_default_row_set WHERE s = 10 ORDER BY k LIMIT 1 SETTINGS use_query_condition_cache = 0;
SELECT k FROM t_memory_add_default_row_set WHERE c = 1 ORDER BY k LIMIT 1 SETTINGS use_query_condition_cache = 0;
SELECT k FROM t_memory_add_default_row_set WHERE ce = 1 ORDER BY k LIMIT 1 SETTINGS use_query_condition_cache = 0;
DROP TABLE t_memory_add_default_row_set;

DROP TABLE IF EXISTS t_memory_add_default_row_set_qcc;
CREATE TABLE t_memory_add_default_row_set_qcc (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_row_set_qcc SELECT number FROM numbers(10000) SETTINGS max_block_size = 10000;
ALTER TABLE t_memory_add_default_row_set_qcc ADD COLUMN r UInt64 DEFAULT rowNumberInBlock();
ALTER TABLE t_memory_add_default_row_set_qcc ADD COLUMN t Tuple(a UInt64) DEFAULT tuple(rowNumberInBlock());
ALTER TABLE t_memory_add_default_row_set_qcc ADD COLUMN c UInt64 DEFAULT t.a;
ALTER TABLE t_memory_add_default_row_set_qcc ADD COLUMN e Tuple(a UInt64) EPHEMERAL tuple(rowNumberInBlock());
ALTER TABLE t_memory_add_default_row_set_qcc ADD COLUMN ce UInt64 DEFAULT e.a;
SELECT count() FROM t_memory_add_default_row_set_qcc WHERE k >= 8192 SETTINGS use_query_condition_cache = 1, log_comment = '05297_row_set_qcc_1';
SELECT min(r) FROM t_memory_add_default_row_set_qcc WHERE k >= 8192 SETTINGS use_query_condition_cache = 1, log_comment = '05297_row_set_qcc_2';
SELECT min(c) FROM t_memory_add_default_row_set_qcc WHERE k >= 8192 SETTINGS use_query_condition_cache = 1;
SELECT min(ce) FROM t_memory_add_default_row_set_qcc WHERE k >= 8192 SETTINGS use_query_condition_cache = 1;
SYSTEM FLUSH LOGS query_log;
-- The first read looks the block up in the cache, the second one, which evaluates `r` for it, does not.
SELECT log_comment, ProfileEvents['QueryConditionCacheHits'], ProfileEvents['QueryConditionCacheMisses']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('05297_row_set_qcc_1', '05297_row_set_qcc_2') AND event_date >= yesterday()
ORDER BY log_comment;
DROP TABLE t_memory_add_default_row_set_qcc;

SELECT 'a default is checked against the settings of the ALTER that adds it, not of the read';
DROP TABLE IF EXISTS t_memory_add_default_gated;
CREATE TABLE t_memory_add_default_gated (k UInt64) ENGINE = Memory;
INSERT INTO t_memory_add_default_gated VALUES (1), (2);
SET allow_suspicious_low_cardinality_types = 1;
ALTER TABLE t_memory_add_default_gated ADD COLUMN c UInt64 DEFAULT toUInt64(CAST(k, 'LowCardinality(UInt8)')) + 10;
SET allow_suspicious_low_cardinality_types = 0;
SELECT k, c FROM t_memory_add_default_gated ORDER BY k;
DROP TABLE t_memory_add_default_gated;

SELECT 'a read resolves only the defaults it evaluates';
DROP TABLE IF EXISTS t_memory_add_default_unread;
SET allow_get_client_http_header = 1;
CREATE TABLE t_memory_add_default_unread (k UInt64, s String DEFAULT 'x' || getClientHTTPHeader('X-05297')) ENGINE = Memory;
INSERT INTO t_memory_add_default_unread (k) VALUES (1), (2);
ALTER TABLE t_memory_add_default_unread ADD COLUMN c UInt64 DEFAULT k + 1;
ALTER TABLE t_memory_add_default_unread ADD COLUMN c2 String DEFAULT s || '!';
ALTER TABLE t_memory_add_default_unread ADD COLUMN d String DEFAULT getClientHTTPHeader('X-05297');
SET allow_get_client_http_header = 0;
SELECT k, c, c2 FROM t_memory_add_default_unread ORDER BY k;
SELECT k, c, c2 FROM t_memory_add_default_unread PREWHERE k >= 1 ORDER BY k;
SELECT k, d FROM t_memory_add_default_unread ORDER BY k; -- { serverError FUNCTION_NOT_ALLOWED }
DROP TABLE t_memory_add_default_unread;

SELECT 'a default naming an EPHEMERAL column that has the name of a subcolumn';
DROP TABLE IF EXISTS t_memory_add_default_ephemeral;
CREATE TABLE t_memory_add_default_ephemeral (k UInt64, a Array(UInt64), `a.size0` UInt64 EPHEMERAL k + 1) ENGINE = Memory;
INSERT INTO t_memory_add_default_ephemeral (k, a) VALUES (7, [10, 20]);
ALTER TABLE t_memory_add_default_ephemeral ADD COLUMN c UInt64 DEFAULT `a.size0`;
SELECT c FROM t_memory_add_default_ephemeral;
SELECT `a.size0`, c FROM t_memory_add_default_ephemeral;
SELECT c, length(a) FROM t_memory_add_default_ephemeral WHERE length(a) = 2 SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 0;
SELECT c, `a.size0` FROM t_memory_add_default_ephemeral PREWHERE k = 7;
-- The array is missing in the block too.
ALTER TABLE t_memory_add_default_ephemeral ADD COLUMN b Array(UInt64) DEFAULT [1, 2, 3];
ALTER TABLE t_memory_add_default_ephemeral ADD COLUMN `b.size0` UInt64 EPHEMERAL k + 2;
ALTER TABLE t_memory_add_default_ephemeral ADD COLUMN d UInt64 DEFAULT `b.size0`;
SELECT `b.size0`, d FROM t_memory_add_default_ephemeral;
SELECT `b.size0`, d, b FROM t_memory_add_default_ephemeral;
DROP TABLE t_memory_add_default_ephemeral;
