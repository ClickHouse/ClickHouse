-- FINAL and SAMPLE written on a view apply to the tables that the view's query reads.

DROP TABLE IF EXISTS t_rmt;
DROP TABLE IF EXISTS t_rmt2;
DROP TABLE IF EXISTS t_mem;
DROP TABLE IF EXISTS t_mt;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS t_s2;

CREATE TABLE t_rmt (id UInt64, val String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY id;
SYSTEM STOP MERGES t_rmt;
INSERT INTO t_rmt VALUES (1, 'old', 1);
INSERT INTO t_rmt VALUES (1, 'new', 2);
INSERT INTO t_rmt VALUES (2, 'only', 1);

CREATE TABLE t_rmt2 (id UInt64, x String, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY id;
SYSTEM STOP MERGES t_rmt2;
INSERT INTO t_rmt2 VALUES (1, 'a', 1);
INSERT INTO t_rmt2 VALUES (1, 'b', 2);

SELECT 'FINAL';
CREATE VIEW v_rmt AS SELECT id, val, ver FROM t_rmt;
SELECT count() FROM v_rmt;
SELECT * FROM v_rmt FINAL ORDER BY ALL;

SELECT 'FINAL join';
CREATE VIEW v_join AS SELECT a.id AS id, a.val AS val, b.x AS x FROM t_rmt AS a INNER JOIN t_rmt2 AS b ON a.id = b.id;
SELECT count() FROM v_join;
SELECT * FROM v_join FINAL ORDER BY ALL;

SELECT 'FINAL union';
CREATE VIEW v_union AS SELECT id, val FROM t_rmt UNION ALL SELECT id, x FROM t_rmt2;
SELECT * FROM v_union FINAL ORDER BY ALL;

SELECT 'FINAL nested view';
CREATE VIEW v_nested AS SELECT * FROM v_rmt;
SELECT * FROM v_nested FINAL ORDER BY ALL;

SELECT 'FINAL parameterized view';
CREATE VIEW pv AS SELECT id, val, ver FROM t_rmt WHERE id = {id:UInt64};
SELECT * FROM pv(id = 1) FINAL ORDER BY ALL;

SELECT 'FINAL view table function';
SELECT * FROM view(SELECT id, val, ver FROM t_rmt) FINAL ORDER BY ALL;

SELECT 'FINAL view over remote';
CREATE VIEW v_remote AS SELECT id, val, ver FROM remote('127.0.0.1', currentDatabase(), t_rmt);
SELECT * FROM v_remote FINAL ORDER BY ALL;

SELECT 'FINAL on tables without FINAL support';
CREATE TABLE t_mem (id UInt64) ENGINE = Memory;
INSERT INTO t_mem VALUES (1), (1);
CREATE VIEW v_mem AS SELECT id FROM t_mem;
SELECT count() FROM v_mem FINAL;
CREATE TABLE t_mt (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mt VALUES (1), (1);
CREATE VIEW v_mt AS SELECT id FROM t_mt;
SELECT count() FROM v_mt FINAL;

CREATE TABLE t_s (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
INSERT INTO t_s SELECT number FROM numbers(10000);
CREATE TABLE t_s2 (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
INSERT INTO t_s2 SELECT number FROM numbers(10000, 5000);

SELECT 'SAMPLE';
CREATE VIEW v_s AS SELECT id FROM t_s;
SELECT (SELECT count() FROM t_s SAMPLE 1/2) < 10000;
SELECT (SELECT sum(id) FROM t_s SAMPLE 1/2) != (SELECT sum(id) FROM t_s SAMPLE 1/2 OFFSET 1/2);
SELECT (SELECT (count(), sum(id)) FROM v_s SAMPLE 1/2) = (SELECT (count(), sum(id)) FROM t_s SAMPLE 1/2);
SELECT (SELECT (count(), sum(id)) FROM v_s SAMPLE 1/2 OFFSET 1/2) = (SELECT (count(), sum(id)) FROM t_s SAMPLE 1/2 OFFSET 1/2);

SELECT 'SAMPLE union';
CREATE VIEW v_s_union AS SELECT id FROM t_s UNION ALL (SELECT id FROM t_s2 UNION ALL SELECT id FROM t_s2);
SELECT (SELECT count() FROM v_s_union SAMPLE 1/2) = (SELECT count() FROM t_s SAMPLE 1/2) + 2 * (SELECT count() FROM t_s2 SAMPLE 1/2);

SELECT 'SAMPLE array join';
CREATE VIEW v_s_array_join AS SELECT id, a FROM t_s ARRAY JOIN [1, 2] AS a;
SELECT (SELECT count() FROM v_s_array_join SAMPLE 1/2) = 2 * (SELECT count() FROM t_s SAMPLE 1/2);

SELECT 'SAMPLE nested view';
CREATE VIEW v_s_nested AS SELECT id FROM v_s;
SELECT (SELECT (count(), sum(id)) FROM v_s_nested SAMPLE 1/2) = (SELECT (count(), sum(id)) FROM t_s SAMPLE 1/2);

SELECT 'SAMPLE view over remote';
CREATE VIEW v_s_remote AS SELECT id FROM remote('127.0.0.1', currentDatabase(), t_s);
SELECT (SELECT (count(), sum(id)) FROM v_s_remote SAMPLE 1/2) = (SELECT (count(), sum(id)) FROM t_s SAMPLE 1/2);

SELECT 'SAMPLE refused';
CREATE VIEW v_s_join AS SELECT a.id AS id FROM t_s AS a INNER JOIN t_s2 AS b ON a.id = b.id;
SELECT count() FROM v_s_join SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_const AS SELECT 1 AS x;
SELECT * FROM v_const SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
SELECT * FROM merge(currentDatabase(), '^v_const$') SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
SELECT count() FROM v_mem SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
SELECT count() FROM v_mt SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_own AS SELECT id FROM t_s SAMPLE 1/10;
SELECT count() FROM v_s_own SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_subquery AS SELECT id FROM (SELECT id FROM t_s);
SELECT count() FROM v_s_subquery SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_cte AS WITH c AS (SELECT id FROM t_s) SELECT id FROM c;
SELECT count() FROM v_s_cte SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_intersect AS SELECT id FROM t_s INTERSECT SELECT id FROM t_s2;
SELECT count() FROM v_s_intersect SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }

SELECT 'SAMPLE on a DEFINER or NONE view';
CREATE VIEW v_s_none SQL SECURITY NONE AS SELECT count() AS c FROM t_s;
SELECT * FROM v_s_none SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_none_proj SQL SECURITY NONE AS SELECT id FROM t_s;
SELECT count() FROM v_s_none_proj;
SELECT count() FROM v_s_none_proj SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};
CREATE VIEW v_s_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM t_s;
GRANT SELECT ON v_s_definer TO {CLICKHOUSE_DATABASE:Identifier};
SELECT (SELECT (count(), sum(id)) FROM v_s_definer SAMPLE 1/2) = (SELECT (count(), sum(id)) FROM t_s SAMPLE 1/2);
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count() FROM v_s_definer;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT count() FROM v_s_definer SAMPLE 1/2; -- { serverError SAMPLING_NOT_SUPPORTED }
CREATE VIEW v_s_definer_policy DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM t_s;
CREATE ROW POLICY p_06192 ON v_s_definer_policy USING id % 2 = 0 TO ALL;
SELECT (SELECT count() FROM v_s_definer_policy SAMPLE 1/2) = (SELECT countIf(id % 2 = 0) FROM t_s SAMPLE 1/2);
DROP ROW POLICY p_06192 ON v_s_definer_policy;
CREATE VIEW v_s_invoker SQL SECURITY INVOKER AS SELECT count() AS c FROM t_s;
SELECT c = (SELECT count() FROM t_s SAMPLE 1/2) FROM v_s_invoker SAMPLE 1/2;

DROP VIEW v_s_invoker;
DROP VIEW v_s_definer_policy;
DROP VIEW v_s_definer;
DROP VIEW v_s_none_proj;
DROP VIEW v_s_none;
DROP VIEW v_s_intersect;
DROP VIEW v_s_cte;
DROP VIEW v_s_subquery;
DROP VIEW v_s_own;
DROP VIEW v_const;
DROP VIEW v_s_join;
DROP VIEW v_s_remote;
DROP VIEW v_s_nested;
DROP VIEW v_s_array_join;
DROP VIEW v_s_union;
DROP VIEW v_s;
DROP VIEW v_mt;
DROP VIEW v_mem;
DROP VIEW v_remote;
DROP VIEW pv;
DROP VIEW v_nested;
DROP VIEW v_union;
DROP VIEW v_join;
DROP VIEW v_rmt;
DROP TABLE t_s2;
DROP TABLE t_s;
DROP TABLE t_mt;
DROP TABLE t_mem;
DROP TABLE t_rmt2;
DROP TABLE t_rmt;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
