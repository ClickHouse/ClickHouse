-- A column named like an expression (as CREATE TABLE ... AS SELECT a = b names it) is not that expression.
-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

-- { echoOn }

CREATE TABLE t (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, `notEquals(a, b)` String,
    x UInt8 ALIAS (a = b) AND (`equals(a, b)` = 7)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_mem (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8) ENGINE = Memory;
INSERT INTO t VALUES (1, 1, 10, 7, 'p'), (1, 2, 20, 7, 'q'), (3, 3, 30, 9, 'r');
INSERT INTO t_mem SELECT a, b, k, `equals(a, b)` FROM t;

SELECT k, `equals(a, b)` FROM t PREWHERE a = b ORDER BY k;
SELECT k, `equals(a, b)` FROM t_mem PREWHERE a = b ORDER BY k;
SELECT k, `notEquals(a, b)` FROM t PREWHERE a != b ORDER BY k;
SELECT k FROM t PREWHERE a = b AND `equals(a, b)` = 7 ORDER BY k;
SELECT k FROM t PREWHERE `equals(a, b)` = 7 AND a = b ORDER BY k;
SELECT k, `equals(a, b)` FROM t ORDER BY k SETTINGS additional_table_filters = {'t': 'a = b'};
SELECT k FROM t ORDER BY k SETTINGS additional_table_filters = {'t': 'a = b AND `equals(a, b)` = 7'};
SELECT k, x FROM t ORDER BY k;

CREATE TABLE t_merge (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, x UInt8 ALIAS a = b)
    ENGINE = Merge(currentDatabase(), '^t_mem$');
SELECT k, x, `equals(a, b)` FROM t_merge ORDER BY k;

CREATE TABLE t_child (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, x UInt8 ALIAS a = b) ENGINE = Memory;
INSERT INTO t_child (a, b, k, `equals(a, b)`) VALUES (1, 1, 10, 7), (1, 2, 20, 7), (3, 3, 30, 9);
CREATE TABLE t_merge_child (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, x UInt8)
    ENGINE = Merge(currentDatabase(), '^t_child$');
SELECT k, x, `equals(a, b)` FROM t_merge_child ORDER BY k;
SELECT k, `equals(a, b)`, x FROM t_merge_child ORDER BY k;

CREATE TABLE t_mut (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, c UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_mut VALUES (1, 1, 10, 7, 5), (1, 2, 20, 7, 5), (3, 3, 30, 9, 5);
ALTER TABLE t_mut UPDATE c = (a = b) WHERE 1 SETTINGS mutations_sync = 2;
SELECT k, c FROM t_mut ORDER BY k;
ALTER TABLE t_mut DELETE WHERE a = b SETTINGS mutations_sync = 2;
SELECT k FROM t_mut ORDER BY k;

CREATE TABLE t_def (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, c UInt8 DEFAULT a = b, m UInt8 MATERIALIZED a = b)
    ENGINE = MergeTree ORDER BY k;
INSERT INTO t_def (a, b, k, `equals(a, b)`) VALUES (1, 1, 10, 7), (1, 2, 20, 7), (3, 3, 30, 9);
SELECT k, c, m FROM t_def ORDER BY k;

CREATE TABLE t_inf1 (a UInt8, b UInt8, `equals(a, b)` UInt16, x DEFAULT a = b, y DEFAULT `equals(a, b)`) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_inf2 (a UInt8, b UInt8, `equals(a, b)` UInt16, y DEFAULT `equals(a, b)`, x DEFAULT a = b) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_inf1 (a, b, `equals(a, b)`) VALUES (1, 1, 300), (1, 2, 301);
INSERT INTO t_inf2 (a, b, `equals(a, b)`) VALUES (1, 1, 300), (1, 2, 301);
SELECT toTypeName(x), toTypeName(y), x, y FROM t_inf1 ORDER BY b;
SELECT toTypeName(x), toTypeName(y), x, y FROM t_inf2 ORDER BY b;

CREATE TABLE t_idx (a UInt8, b UInt8, `bitAnd(a, b)` UInt8) ENGINE = MergeTree ORDER BY `bitAnd(a, b)`
    SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_idx VALUES (1, 1, 0), (1, 2, 0), (3, 3, 1), (4, 5, 1), (6, 6, 2);
SELECT ranges FROM mergeTreeAnalyzeIndexes(currentDatabase(), t_idx, `bitAnd(a, b)` = 0 AND bitAnd(a, b));
SELECT ranges FROM mergeTreeAnalyzeIndexes(currentDatabase(), t_idx, indexHint(`bitAnd(a, b)` = 0 AND bitAnd(a, b)));

CREATE TABLE t_lam (a UInt8, arr Array(UInt8), `x UInt8 -> equals(x, a)` UInt8, d UInt8 DEFAULT arrayExists(x -> x = a, arr))
    ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lam (a, arr, `x UInt8 -> equals(x, a)`) VALUES (1, [1, 2], 7), (3, [1, 2], 7);
SELECT a, d, `x UInt8 -> equals(x, a)` FROM t_lam ORDER BY a;

CREATE TABLE t_lam2 (a UInt8, arr Array(UInt8), `equals(x, a)` UInt8,
    c Array(UInt8) DEFAULT arrayMap(x -> x = a, arr), s Array(UInt8) DEFAULT arrayMap(x -> `equals(x, a)`, arr))
    ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lam2 (a, arr, `equals(x, a)`) VALUES (1, [1, 2], 7);
SELECT c, s FROM t_lam2;
ALTER TABLE t_lam2 UPDATE c = arrayMap(x -> `equals(x, a)`, arr), s = arrayMap(x -> x = a, arr) WHERE 1 SETTINGS mutations_sync = 2;
SELECT c, s FROM t_lam2;

CREATE TABLE t_lam3 (a UInt8, b UInt8, arr Array(UInt8), `equals(a, b)` UInt8,
    d ALIAS arrayMap(`__FUNCTION.equals(a, b)` -> (a = b, `__FUNCTION.equals(a, b)`), arr),
    c Array(Tuple(UInt8, UInt8)) DEFAULT arrayMap(`__FUNCTION.equals(a, b)` -> (a = b, `__FUNCTION.equals(a, b)`), arr),
    s Array(Tuple(UInt8, UInt8)) DEFAULT arrayMap(`__FUNCTION.equals(a, b)` -> (`__FUNCTION.equals(a, b)`, `__FUNCTION.equals(a, b)`), arr))
    ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lam3 (a, b, arr, `equals(a, b)`) VALUES (1, 1, [7, 8], 0);
SELECT d, c, s FROM t_lam3;
SELECT a FROM t_lam3 PREWHERE has(arrayMap(`__FUNCTION.equals(a, b)` -> (a = b, `__FUNCTION.equals(a, b)`), arr), (1, 7));
ALTER TABLE t_lam3 UPDATE c = arrayMap(`__FUNCTION.equals(a, b)` -> (`__FUNCTION.equals(a, b)`, `__FUNCTION.equals(a, b)`), arr),
    s = arrayMap(`__FUNCTION.equals(a, b)` -> (a = b, `__FUNCTION.equals(a, b)`), arr) WHERE 1 SETTINGS mutations_sync = 2;
SELECT c, s FROM t_lam3;

CREATE TABLE t_rp1 (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_rp2 AS t_rp1;
CREATE TABLE t_rp_log1 (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8) ENGINE = Log;
CREATE TABLE t_rp_log2 AS t_rp_log1;
CREATE TABLE t_rp_alias (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, x UInt8 ALIAS a = b) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_rp_virt (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8, tv String ALIAS concat(_table, ':', toString(k)))
    ENGINE = MergeTree ORDER BY k;
INSERT INTO t_rp1 VALUES (1, 1, 10, 7), (1, 2, 20, 7), (3, 3, 30, 9);
INSERT INTO t_rp2 SELECT * FROM t_rp1;
INSERT INTO t_rp_log1 SELECT * FROM t_rp1;
INSERT INTO t_rp_log2 SELECT * FROM t_rp1;
INSERT INTO t_rp_alias SELECT * FROM t_rp1;
INSERT INTO t_rp_virt SELECT * FROM t_rp1;
CREATE TABLE m_rp1 (a UInt8, b UInt8, k UInt64, `equals(a, b)` UInt8) ENGINE = Merge(currentDatabase(), '^t_rp1$');
CREATE TABLE m_rp2 AS m_rp1 ENGINE = Merge(currentDatabase(), '^t_rp2$');
CREATE TABLE m_rp_log AS m_rp1 ENGINE = Merge(currentDatabase(), '^t_rp_log[12]$');
CREATE TABLE m_rp_alias AS m_rp1 ENGINE = Merge(currentDatabase(), '^t_rp_alias$');
CREATE TABLE m_rp_virt AS m_rp1 ENGINE = Merge(currentDatabase(), '^t_rp_virt$');
CREATE ROW POLICY p_05394_rp1 ON t_rp1 USING `equals(a, b)` = 7 AND a = b TO ALL;
CREATE ROW POLICY p_05394_rp2 ON t_rp2 USING a = b AND `equals(a, b)` = 7 TO ALL;
CREATE ROW POLICY p_05394_rp_log1 ON t_rp_log1 USING `equals(a, b)` = 7 AND a = b TO ALL;
CREATE ROW POLICY p_05394_rp_log2 ON t_rp_log2 USING a = b AND `equals(a, b)` = 7 TO ALL;
CREATE ROW POLICY p_05394_rp_alias ON t_rp_alias USING x AND `equals(a, b)` = 7 TO ALL;
CREATE ROW POLICY p_05394_rp_virt ON t_rp_virt USING tv != '' AND `equals(a, b)` = 7 AND a = b TO ALL;
SELECT k FROM t_rp1 ORDER BY k;
SELECT k, `equals(a, b)` FROM m_rp1 ORDER BY k;
SELECT k, `equals(a, b)` FROM m_rp2 ORDER BY k;
SELECT _table, k FROM m_rp_log ORDER BY _table, k;
SELECT k FROM m_rp_alias ORDER BY k;
SELECT k FROM m_rp_virt ORDER BY k SETTINGS optimize_move_to_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SELECT k FROM m_rp_virt ORDER BY k SETTINGS optimize_move_to_prewhere = 0, enable_multiple_prewhere_read_steps = 0;

-- { echoOff }

DROP TABLE t_merge;
DROP TABLE t_merge_child;
DROP TABLE t;
DROP TABLE t_mem;
DROP TABLE t_child;
DROP TABLE t_mut;
DROP TABLE t_def;
DROP TABLE t_inf1;
DROP TABLE t_inf2;
DROP TABLE t_idx;
DROP TABLE t_lam;
DROP TABLE t_lam2;
DROP TABLE t_lam3;
DROP ROW POLICY p_05394_rp1 ON t_rp1;
DROP ROW POLICY p_05394_rp2 ON t_rp2;
DROP ROW POLICY p_05394_rp_log1 ON t_rp_log1;
DROP ROW POLICY p_05394_rp_log2 ON t_rp_log2;
DROP ROW POLICY p_05394_rp_alias ON t_rp_alias;
DROP ROW POLICY p_05394_rp_virt ON t_rp_virt;
DROP TABLE m_rp1;
DROP TABLE m_rp2;
DROP TABLE m_rp_log;
DROP TABLE m_rp_alias;
DROP TABLE m_rp_virt;
DROP TABLE t_rp1;
DROP TABLE t_rp2;
DROP TABLE t_rp_log1;
DROP TABLE t_rp_log2;
DROP TABLE t_rp_alias;
DROP TABLE t_rp_virt;
