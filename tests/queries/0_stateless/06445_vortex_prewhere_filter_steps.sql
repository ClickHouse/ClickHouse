-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds

-- A PREWHERE or row policy condition over a Vortex file is split: the conjuncts that translate are
-- applied inside the scan, the rest become a step that ClickHouse evaluates on the scanned rows.
-- Per `input_format_vortex_filter_push_down` in docs/reference/formats/Vortex.mdx, the scan only
-- widens the condition - it keeps at least every matching row and ClickHouse reapplies the full
-- filter - so the rows cannot change. Each query below is therefore run twice: once split between
-- the scan and its step, once with the whole condition applied by ClickHouse alone.

DROP TABLE IF EXISTS t_06445;
CREATE TABLE t_06445 (id UInt32, b Bool, u UInt8, s String) ENGINE = File(Vortex);
INSERT INTO t_06445 SELECT
    toUInt32(number) AS id,
    (number % 3 = 0)::Bool AS b,
    toUInt8(number % 3 = 0) AS u,
    concat('a', toString(number % 10)) AS s
FROM numbers(1000);

-- The whole condition translates, and the query reads the column it filters by, so the scan keeps
-- that column instead of dropping it after the filter.
SELECT b, count() FROM t_06445 PREWHERE b GROUP BY b ORDER BY b;
SELECT b, count() FROM t_06445 WHERE b GROUP BY b ORDER BY b
SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- One conjunct translates; the two that do not are joined again into the condition of the step.
-- Each of them is selective on its own: without `upper(s) != 'A7'` the answer is 90, without
-- `lower(s) > 'a3'` it is 60, and a disjunction of the two would give 100.
SELECT count() FROM t_06445 PREWHERE id < 100 AND lower(s) > 'a3' AND upper(s) != 'A7';
SELECT count() FROM t_06445 WHERE id < 100 AND lower(s) > 'a3' AND upper(s) != 'A7'
SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- The single conjunct left to the step is a column that the step already returns.
SELECT u, count() FROM t_06445 PREWHERE u AND id < 100 GROUP BY u ORDER BY u;
SELECT u, count() FROM t_06445 WHERE u AND id < 100 GROUP BY u ORDER BY u
SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- A row policy and a PREWHERE leave a step each, and both steps need the same column, which the
-- query itself does not read. The policy halves the rows that the PREWHERE keeps: without it the
-- answer is 100.
DROP ROW POLICY IF EXISTS p_06445 ON t_06445;
CREATE ROW POLICY p_06445 ON t_06445 USING upper(s) != 'A9' TO ALL;
SELECT count() FROM t_06445 PREWHERE id < 500 AND lower(s) > 'a7';
DROP ROW POLICY p_06445 ON t_06445;
SELECT count() FROM t_06445 WHERE upper(s) != 'A9' AND id < 500 AND lower(s) > 'a7'
SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

DROP TABLE t_06445;
