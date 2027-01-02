-- A Merge table reads nothing of a source table for a Tuple element that the source lacks: the value is the default.

SET print_pretty_type_names = 0;
SET use_variant_as_common_type = 1;

DROP TABLE IF EXISTS mmt_m_old;
DROP TABLE IF EXISTS mmt_m_old_n;
DROP TABLE IF EXISTS mmt_m_nested;
DROP TABLE IF EXISTS mmt_m_nt;
DROP TABLE IF EXISTS mmt_m_arr;
DROP TABLE IF EXISTS mmt_m_def;
DROP TABLE IF EXISTS mmt_m_dis;
DROP TABLE IF EXISTS mmt_m_alias;
DROP TABLE IF EXISTS mmt_m_own_alias;
DROP TABLE IF EXISTS mmt_m_own_rp;
DROP TABLE IF EXISTS mmt_src_old;
DROP TABLE IF EXISTS mmt_src_new;
DROP TABLE IF EXISTS mmt_src_nested;
DROP TABLE IF EXISTS mmt_src_nt;
DROP TABLE IF EXISTS mmt_src_arr;
DROP TABLE IF EXISTS mmt_src_def;
DROP TABLE IF EXISTS mmt_src_dis;
DROP TABLE IF EXISTS mmt_src_alias;
DROP TABLE IF EXISTS mmt_src_own_alias;
DROP TABLE IF EXISTS mmt_src_own_rp;

CREATE TABLE mmt_src_old (k UInt8, t Tuple(x UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_old SELECT number % 10, tuple(number) FROM numbers(1000);
CREATE TABLE mmt_m_old (k UInt8, t Tuple(x UInt64, y UInt64)) ENGINE = Merge(currentDatabase(), '^mmt_src_old$');
CREATE TABLE mmt_m_old_n (k UInt8, t Tuple(x UInt64, y Nullable(UInt64))) ENGINE = Merge(currentDatabase(), '^mmt_src_old$');

SELECT '-- t is not read for t.y';
SELECT sum(t.y) FROM mmt_m_old SETTINGS log_comment = '06298_merge_missing_tuple_element_default_old';
SYSTEM FLUSH LOGS query_log;
-- t.x alone is 8000 bytes.
SELECT read_bytes < 8 * 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06298_merge_missing_tuple_element_default_old';

SELECT '-- values';
SELECT k, t.y FROM mmt_m_old ORDER BY t.x LIMIT 3;
SELECT sum(t.y), count() FROM mmt_m_old;
SELECT k, t.x, t.y FROM mmt_m_old ORDER BY t.x LIMIT 3;
SELECT k, t, t.y FROM mmt_m_old ORDER BY t.x LIMIT 3;
SELECT t.y, t.y.null, toTypeName(t.y) FROM mmt_m_old_n ORDER BY t.x LIMIT 3;
SELECT count() FROM mmt_m_old_n WHERE t.y IS NULL;

SELECT '-- nested';
CREATE TABLE mmt_src_nested (k UInt8, t Tuple(a Tuple(x UInt64))) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_nested SELECT number % 10, tuple(tuple(number)) FROM numbers(1000);
CREATE TABLE mmt_m_nested (k UInt8, t Tuple(a Tuple(x UInt64, y UInt64), b Tuple(p UInt64))) ENGINE = Merge(currentDatabase(), '^mmt_src_nested$');
SELECT k, t.a.x, t.a.y, t.b, t.b.p FROM mmt_m_nested ORDER BY t.a.x LIMIT 3;
SELECT sum(t.a.y), sum(t.b.p), count() FROM mmt_m_nested SETTINGS log_comment = '06298_merge_missing_tuple_element_default_nested';
SYSTEM FLUSH LOGS query_log;
SELECT read_bytes < 8 * 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06298_merge_missing_tuple_element_default_nested';

SELECT '-- the column is still read';
-- Nullable(Tuple): a NULL row has a NULL element.
CREATE TABLE mmt_src_nt (k UInt8, t Nullable(Tuple(x UInt64))) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_nt VALUES (1, tuple(1)), (2, NULL), (3, tuple(3));
CREATE TABLE mmt_m_nt (k UInt8, t Nullable(Tuple(x UInt64, y UInt64))) ENGINE = Merge(currentDatabase(), '^mmt_src_nt$');
SELECT k, t, t.y FROM mmt_m_nt ORDER BY k;
-- Array(Tuple): the sizes come from the data.
CREATE TABLE mmt_src_arr (k UInt8, a Array(Tuple(x UInt64))) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_arr VALUES (1, [tuple(1), tuple(2)]), (2, []), (3, [tuple(3)]);
CREATE TABLE mmt_m_arr (k UInt8, a Array(Tuple(x UInt64, y UInt64))) ENGINE = Merge(currentDatabase(), '^mmt_src_arr$');
SELECT k, a.y FROM mmt_m_arr ORDER BY k;
-- A column with a DEFAULT expression.
CREATE TABLE mmt_src_def (k UInt8, t Tuple(x UInt64) DEFAULT tuple(k)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_def (k) VALUES (1), (2);
CREATE TABLE mmt_m_def (k UInt8, t Tuple(x UInt64, y UInt64)) ENGINE = Merge(currentDatabase(), '^mmt_src_def$');
SELECT k, t.x, t.y FROM mmt_m_def ORDER BY k;
-- Tuples without an element name in common are converted by position.
CREATE TABLE mmt_src_dis (k UInt8, t Tuple(b UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_dis VALUES (1, tuple(10)), (2, tuple(20));
CREATE TABLE mmt_m_dis (k UInt8, t Tuple(a UInt64)) ENGINE = Merge(currentDatabase(), '^mmt_src_dis$');
SELECT k, t.a FROM mmt_m_dis ORDER BY k;

SELECT '-- a child with an ALIAS column';
CREATE TABLE mmt_src_alias (k UInt8, t Tuple(x UInt64), a UInt64 ALIAS t.x) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_alias SELECT number % 10, tuple(number) FROM numbers(1000);
CREATE TABLE mmt_m_alias (k UInt8, t Tuple(x UInt64, y UInt64)) ENGINE = Merge(currentDatabase(), '^mmt_src_alias$');
SELECT t.y FROM mmt_m_alias FORMAT Null SETTINGS log_comment = '06298_merge_missing_tuple_element_default_alias';
SYSTEM FLUSH LOGS query_log;
SELECT read_bytes < 8 * 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06298_merge_missing_tuple_element_default_alias';
SELECT k, t.x, t.y FROM mmt_m_alias ORDER BY t.x LIMIT 2;

SELECT '-- the ALIAS column and the row policy of a child read its own subcolumn t.y.z';
CREATE TABLE mmt_src_own_alias (k UInt8, t Tuple(x UInt64), `t.y` Tuple(z UInt64), v UInt64 ALIAS `t.y`.z) ENGINE = Memory;
INSERT INTO mmt_src_own_alias (k, t, `t.y`) VALUES (1, tuple(9), tuple(5)), (2, tuple(8), tuple(6));
CREATE TABLE mmt_m_own_alias (k UInt8, t Tuple(x UInt64, y Tuple(z UInt64)), v UInt64) ENGINE = Merge(currentDatabase(), '^mmt_src_own_alias$');
SELECT k, v FROM mmt_m_own_alias ORDER BY k;
SELECT k, v, t.y.z FROM mmt_m_own_alias ORDER BY k;
CREATE TABLE mmt_src_own_rp (k UInt8, t Tuple(x UInt64), `t.y` Tuple(z UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_own_rp (k, t, `t.y`) VALUES (1, tuple(9), tuple(5)), (2, tuple(8), tuple(6));
CREATE TABLE mmt_m_own_rp (k UInt8, t Tuple(x UInt64, y Tuple(z UInt64))) ENGINE = Merge(currentDatabase(), '^mmt_src_own_rp$');
CREATE ROW POLICY 06298_p_own ON mmt_src_own_rp USING `t.y`.z = 5 AS PERMISSIVE TO ALL;
SELECT k FROM mmt_m_own_rp ORDER BY k;
SELECT k, t.x, t.y.z FROM mmt_m_own_rp ORDER BY k;
DROP ROW POLICY 06298_p_own ON mmt_src_own_rp;

SELECT '-- merge() over both versions';
CREATE TABLE mmt_src_new (k UInt8, t Tuple(x UInt64, y UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mmt_src_new VALUES (100, (5000, 21)), (101, (5001, 22));
SELECT toTypeName(t) FROM merge(currentDatabase(), '^mmt_src_(old|new)$') LIMIT 1;
SELECT k, t.x, t.y FROM merge(currentDatabase(), '^mmt_src_(old|new)$') WHERE t.x IN (0, 999, 5000, 5001) ORDER BY t.x;
SELECT sum(t.y), count() FROM merge(currentDatabase(), '^mmt_src_(old|new)$');

DROP TABLE mmt_m_old;
DROP TABLE mmt_m_old_n;
DROP TABLE mmt_m_nested;
DROP TABLE mmt_m_nt;
DROP TABLE mmt_m_arr;
DROP TABLE mmt_m_def;
DROP TABLE mmt_m_dis;
DROP TABLE mmt_m_alias;
DROP TABLE mmt_m_own_alias;
DROP TABLE mmt_m_own_rp;
DROP TABLE mmt_src_old;
DROP TABLE mmt_src_new;
DROP TABLE mmt_src_nested;
DROP TABLE mmt_src_nt;
DROP TABLE mmt_src_arr;
DROP TABLE mmt_src_def;
DROP TABLE mmt_src_dis;
DROP TABLE mmt_src_alias;
DROP TABLE mmt_src_own_alias;
DROP TABLE mmt_src_own_rp;
