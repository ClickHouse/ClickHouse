-- Tags: no-parallel-replicas
-- no-parallel-replicas: the rewrite does not apply with parallel replicas, so the plans differ.
-- Random settings limits: enable_shared_storage_snapshot_in_query=(1, None); optimize_read_in_order=(1, None); query_plan_reuse_storage_ordering_for_window_functions=(1, None); force_primary_key_reverse_order=(0, 0)

-- A correlated scalar `count` or `sum` over the preceding rows of the same group is computed as a window function.
-- Each result case runs once without the rewrite (mode 0) and once with it (mode 1), and both must give the same rows.
-- The rewrite is skipped under sort and group-by limits, which the CI profile sets, and for tables whose sorting key
-- does not start with the columns of the equalities.
SET max_rows_to_sort = 0, max_bytes_to_sort = 0, max_rows_to_group_by = 0;

DROP TABLE IF EXISTS t_cswin;
DROP TABLE IF EXISTS t_cswin_other;
DROP TABLE IF EXISTS t_cswin_small;
DROP TABLE IF EXISTS t_cswin_mem;
DROP TABLE IF EXISTS t_cswin_rp;
DROP TABLE IF EXISTS t_cswin_def;
DROP TABLE IF EXISTS t_cswin_unordered;
DROP TABLE IF EXISTS t_cswin_part;
DROP TABLE IF EXISTS res;
DROP VIEW IF EXISTS v_cswin;

CREATE TABLE t_cswin (k UInt32, s LowCardinality(String), d Date, dec Decimal(10, 2), v UInt32, id UInt64, f Float64, n Nullable(UInt32))
ENGINE = MergeTree ORDER BY (k, s);
INSERT INTO t_cswin SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(120);
INSERT INTO t_cswin SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(40);

CREATE TABLE t_cswin_other AS t_cswin;
INSERT INTO t_cswin_other SELECT * FROM t_cswin WHERE id % 2 = 0;

CREATE TABLE t_cswin_mem AS t_cswin ENGINE = Memory;
INSERT INTO t_cswin_mem SELECT * FROM t_cswin;

CREATE TABLE t_cswin_rp AS t_cswin;
INSERT INTO t_cswin_rp SELECT * FROM t_cswin;
DROP ROW POLICY IF EXISTS rp_06186 ON t_cswin_rp;
CREATE ROW POLICY rp_06186 ON t_cswin_rp USING v > 3 TO ALL;

CREATE TABLE t_cswin_def AS t_cswin;
INSERT INTO t_cswin_def SELECT * FROM t_cswin;
ALTER TABLE t_cswin_def ADD COLUMN w UInt64 DEFAULT rand64();

CREATE TABLE t_cswin_unordered AS t_cswin ENGINE = MergeTree ORDER BY id;
INSERT INTO t_cswin_unordered SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(120);
INSERT INTO t_cswin_unordered SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(40);

CREATE TABLE t_cswin_part AS t_cswin ENGINE = MergeTree PARTITION BY k % 3 ORDER BY k;
INSERT INTO t_cswin_part SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(120);
INSERT INTO t_cswin_part SELECT number % 7, toString(number % 3), toDate('2026-01-01') + number % 5, (number % 9) / 4, number % 11, number, (number % 4) / 2, if(number % 5 = 0, NULL, number % 6) FROM numbers(40);

CREATE TABLE t_cswin_small (k UInt32, v UInt32, id UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_cswin_small VALUES (1, 10, 1), (1, 20, 2), (1, 20, 3), (1, 30, 3), (1, 40, 4), (1, 40, 5), (2, 5, 6), (2, 5, 7), (2, 15, 7), (2, 25, 8), (2, 25, 9), (2, 35, 10);

CREATE VIEW v_cswin AS SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) AS c FROM t_cswin AS o;

CREATE TABLE res (label String, mode UInt8, k UInt32, x UInt64, c Nullable(Decimal(38, 2))) ENGINE = Memory;

SELECT '-- the shapes of the issue, without and with the rewrite';

SET correlated_subqueries_rewrite_to_window_functions = 0;
SELECT k, v, id FROM t_cswin_small AS o WHERE COALESCE((SELECT count() FROM t_cswin_small AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 ORDER BY k, v, id;
SELECT k, id, (SELECT sum(v) FROM t_cswin_small AS i WHERE i.k = o.k AND i.id <= o.id) AS running FROM t_cswin_small AS o ORDER BY k, id, v;
SET correlated_subqueries_rewrite_to_window_functions = 1;
SELECT k, v, id FROM t_cswin_small AS o WHERE COALESCE((SELECT count() FROM t_cswin_small AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 ORDER BY k, v, id;
SELECT k, id, (SELECT sum(v) FROM t_cswin_small AS i WHERE i.k = o.k AND i.id <= o.id) AS running FROM t_cswin_small AS o ORDER BY k, id, v;

-- The same statements run in both modes, `mode` is the value of the setting.
SET correlated_subqueries_rewrite_to_window_functions = 0;
INSERT INTO res SELECT 'P1', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'P2', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P3', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE o.k = i.k AND o.v < i.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P4', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'P5', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, (SELECT sum(id) FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v), (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P6', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.s = o.s AND i.k = o.k AND i.d < o.d) FROM t_cswin AS o;
INSERT INTO res SELECT 'P7', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.dec <= o.dec) FROM t_cswin AS o;
INSERT INTO res SELECT 'P8', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) AS c FROM t_cswin AS o WHERE c < 3;
INSERT INTO res SELECT 'P9a', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 ORDER BY k, v DESC, id LIMIT 5;
INSERT INTO res SELECT DISTINCT 'P9b', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'P9c', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o ORDER BY k, id LIMIT 1 BY k;
INSERT INTO res SELECT 'P9d', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o
    UNION ALL SELECT 'P9d', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'N4', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 AND o.id % 2 = 0;
INSERT INTO res SELECT 'N9', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS additional_table_filters = {'o': 'v > 3'};
INSERT INTO res SELECT 'N12', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin_mem AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_mem AS o;
INSERT INTO res SELECT 'N13', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin_rp AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_rp AS o;
INSERT INTO res SELECT 'N15', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'N20', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, c FROM (SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) AS c FROM t_cswin AS o) WHERE k = 1;
INSERT INTO res SELECT 'N21', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, c FROM v_cswin WHERE k = 1;
INSERT INTO res SELECT 'N25', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin_unordered AS o WHERE COALESCE((SELECT count() FROM t_cswin_unordered AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'N28', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin_part AS o WHERE COALESCE((SELECT count() FROM t_cswin_part AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;

SET correlated_subqueries_rewrite_to_window_functions = 1;
INSERT INTO res SELECT 'P1', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'P2', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P3', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE o.k = i.k AND o.v < i.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P4', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'P5', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, (SELECT sum(id) FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v), (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v) FROM t_cswin AS o;
INSERT INTO res SELECT 'P6', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.s = o.s AND i.k = o.k AND i.d < o.d) FROM t_cswin AS o;
INSERT INTO res SELECT 'P7', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.dec <= o.dec) FROM t_cswin AS o;
INSERT INTO res SELECT 'P8', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) AS c FROM t_cswin AS o WHERE c < 3;
INSERT INTO res SELECT 'P9a', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 ORDER BY k, v DESC, id LIMIT 5;
INSERT INTO res SELECT DISTINCT 'P9b', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'P9c', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o ORDER BY k, id LIMIT 1 BY k;
INSERT INTO res SELECT 'P9d', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o
    UNION ALL SELECT 'P9d', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o;
INSERT INTO res SELECT 'N4', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 AND o.id % 2 = 0;
INSERT INTO res SELECT 'N9', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS additional_table_filters = {'o': 'v > 3'};
INSERT INTO res SELECT 'N12', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin_mem AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_mem AS o;
INSERT INTO res SELECT 'N13', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT count() FROM t_cswin_rp AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_rp AS o;
INSERT INTO res SELECT 'N15', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'N20', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, c FROM (SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) AS c FROM t_cswin AS o) WHERE k = 1;
INSERT INTO res SELECT 'N21', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, c FROM v_cswin WHERE k = 1;
INSERT INTO res SELECT 'N25', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin_unordered AS o WHERE COALESCE((SELECT count() FROM t_cswin_unordered AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;
INSERT INTO res SELECT 'N28', getSetting('correlated_subqueries_rewrite_to_window_functions'), k, id, NULL FROM t_cswin_part AS o WHERE COALESCE((SELECT count() FROM t_cswin_part AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3;

SELECT '-- result checksums, the same in both modes';
SELECT label, mode, count(), sum(sipHash64(k, x, ifNull(c, 4242), isNull(c))) FROM res GROUP BY label, mode ORDER BY label, mode;

SELECT '-- rewritten: has a Window step, has no Join, reads in order';
SELECT 'P1', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, v FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3);
SELECT 'P2', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o);
SELECT 'P3', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE o.k = i.k AND o.v < i.v) FROM t_cswin AS o);
SELECT 'P4', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o);
SELECT 'P5', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, (SELECT sum(id) FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v), (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v) FROM t_cswin AS o);
SELECT 'P6', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.s = o.s AND i.k = o.k AND i.d < o.d) FROM t_cswin AS o);
SELECT 'P7', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.dec <= o.dec) FROM t_cswin AS o);
SELECT 'P8', countIf(explain ILIKE '%Window (%') = 1, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) AS c FROM t_cswin AS o WHERE c < 3);
SELECT 'P9a', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 ORDER BY k, v DESC, id LIMIT 5);
SELECT 'P9b', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT DISTINCT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o);
SELECT 'P9c', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o ORDER BY k, id LIMIT 1 BY k);
SELECT 'P9d', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') = 2 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v < o.v) FROM t_cswin AS o
    UNION ALL SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o);

SELECT '-- not rewritten: has no Window step, has a Join';
SELECT 'N1', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.n > o.n) FROM t_cswin AS o);
SELECT 'N2', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.f > o.f) FROM t_cswin AS o);
SELECT 'N3', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v AND i.id > 10) FROM t_cswin AS o);
SELECT 'N4', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3 AND o.id % 2 = 0);
SELECT 'N5', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin_other AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o);
SELECT 'N6', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o);
SELECT 'N7', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v AND i.id > o.id) FROM t_cswin AS o);
SELECT 'N8', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS max_rows_to_sort = 1000000);
SELECT 'N9', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS additional_table_filters = {'o': 'v > 3'});
SELECT 'N10', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS correlated_subqueries_rewrite_to_window_functions = 0);
SELECT 'N11', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT o.k, o.id, o.v, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o JOIN t_cswin_other AS x ON o.id = x.id);
SELECT 'N12', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin_mem AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_mem AS o);
SELECT 'N13', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin_rp AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin_rp AS o);
SELECT 'N14', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS max_rows_to_read = 1000000, read_overflow_mode = 'break');
SELECT 'N15', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o WHERE COALESCE((SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3);
SELECT 'N17', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT groupArray(v) FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v) FROM t_cswin AS o);
SELECT 'N18', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT max(v) FROM t_cswin AS i WHERE i.k = o.k AND i.v >= o.v) FROM t_cswin AS o);
SELECT 'N19', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS max_rows_to_group_by = 1000000);
SELECT 'N20', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT * FROM (SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) AS c FROM t_cswin AS o) WHERE k = 1);
SELECT 'N21', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT * FROM v_cswin WHERE k = 1);
SELECT 'N22', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin_def AS i WHERE i.k = o.k AND i.w > o.w) FROM t_cswin_def AS o);
SELECT 'N23', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS apply_mutations_on_fly = 1);
SELECT 'N24', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.v > o.v) FROM t_cswin AS o SETTINGS enable_shared_storage_snapshot_in_query = 0);
SELECT 'N25', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, v FROM t_cswin_unordered AS o WHERE COALESCE((SELECT count() FROM t_cswin_unordered AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3);
SELECT 'N26', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o SETTINGS optimize_read_in_order = 0);
SELECT 'N27', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o SETTINGS query_plan_reuse_storage_ordering_for_window_functions = 0);
SELECT 'N28', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, v FROM t_cswin_part AS o WHERE COALESCE((SELECT count() FROM t_cswin_part AS i WHERE i.k = o.k AND i.v > o.v), 0) < 3);
SELECT 'N29', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT count() FROM t_cswin AS i WHERE i.k = o.k AND i.d = o.d AND i.v > o.v) FROM t_cswin AS o);
SELECT 'N30', countIf(explain ILIKE '%Window%') > 0, countIf(explain ILIKE '%Join%') > 0, countIf(explain ILIKE '%Read type: InOrder%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT k, id, (SELECT sum(v) FROM t_cswin AS i WHERE i.k = o.k AND i.id <= o.id) FROM t_cswin AS o SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas', parallel_replicas_for_non_replicated_merge_tree = 1);

SELECT '-- a materialized view reads the inserted block, in both modes';
DROP TABLE IF EXISTS src_0;
DROP TABLE IF EXISTS src_1;
DROP TABLE IF EXISTS dst_0;
DROP TABLE IF EXISTS dst_1;
CREATE TABLE src_0 (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE src_1 (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE dst_0 (k UInt32, v UInt32, c Nullable(UInt64)) ENGINE = MergeTree ORDER BY (k, v);
CREATE TABLE dst_1 (k UInt32, v UInt32, c Nullable(UInt64)) ENGINE = MergeTree ORDER BY (k, v);
CREATE MATERIALIZED VIEW mv_0 TO dst_0 AS SELECT k, v, (SELECT count() FROM src_0 AS i WHERE i.k = o.k AND i.v > o.v) AS c FROM src_0 AS o;
CREATE MATERIALIZED VIEW mv_1 TO dst_1 AS SELECT k, v, (SELECT count() FROM src_1 AS i WHERE i.k = o.k AND i.v > o.v) AS c FROM src_1 AS o;
SET correlated_subqueries_rewrite_to_window_functions = 0;
INSERT INTO src_0 VALUES (1, 10), (1, 20), (1, 30);
INSERT INTO src_0 VALUES (1, 15), (1, 30);
SET correlated_subqueries_rewrite_to_window_functions = 1;
INSERT INTO src_1 VALUES (1, 10), (1, 20), (1, 30);
INSERT INTO src_1 VALUES (1, 15), (1, 30);
SELECT 'dst_0', * FROM dst_0 ORDER BY ALL;
SELECT 'dst_1', * FROM dst_1 ORDER BY ALL;

DROP TABLE mv_0;
DROP TABLE mv_1;
DROP TABLE src_0;
DROP TABLE src_1;
DROP TABLE dst_0;
DROP TABLE dst_1;
DROP ROW POLICY rp_06186 ON t_cswin_rp;
DROP VIEW v_cswin;
DROP TABLE res;
DROP TABLE t_cswin;
DROP TABLE t_cswin_other;
DROP TABLE t_cswin_small;
DROP TABLE t_cswin_mem;
DROP TABLE t_cswin_rp;
DROP TABLE t_cswin_def;
DROP TABLE t_cswin_unordered;
DROP TABLE t_cswin_part;
