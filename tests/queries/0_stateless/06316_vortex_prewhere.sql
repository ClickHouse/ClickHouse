-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds

-- PREWHERE and row policies over a Vortex file give the same rows as a read without them in the scan.

DROP TABLE IF EXISTS t_06316;
CREATE TABLE t_06316 (id UInt32, s String, n Nullable(Int32), f Float64) ENGINE = File(Vortex);
INSERT INTO t_06316 SELECT
    toUInt32(number) AS id,
    concat(if(number % 4 = 0, 'B', 'a'), toString(number % 10)) AS s,
    if(number % 5 = 0, NULL, toInt32(number % 7)) AS n,
    if(number % 9 = 0, -0., number / 11) AS f
FROM numbers(2000);

-- Each query runs with PREWHERE, then with the condition applied by ClickHouse alone.
SELECT count(), sum(id) FROM t_06316 WHERE id < 1000 AND lower(s) = 'b4';
SELECT count(), sum(id) FROM t_06316 WHERE id < 1000 AND lower(s) = 'b4' SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT count(), sum(id) FROM t_06316 PREWHERE n > 3 WHERE f < 50;
SELECT count(), sum(id) FROM t_06316 WHERE n > 3 AND f < 50 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT count(), sum(id) FROM t_06316 PREWHERE n;
SELECT count(), sum(id) FROM t_06316 WHERE n SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT count() FROM t_06316 WHERE s LIKE 'a%' AND id > 10 AND f = 0;
SELECT count() FROM t_06316 WHERE s LIKE 'a%' AND id > 10 AND f = 0 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT id % 2 = 0 AS c, count() FROM t_06316 PREWHERE c GROUP BY c;
SELECT id % 2 = 0 AS c, count() FROM t_06316 WHERE c GROUP BY c SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT id < 500 AND lower(s) = 'a3' AS c, count(), sum(id) FROM t_06316 PREWHERE c GROUP BY c;
SELECT id < 500 AND lower(s) = 'a3' AS c, count(), sum(id) FROM t_06316 WHERE c GROUP BY c SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT lower(s) AS l, count(), sum(id) FROM t_06316 PREWHERE id < 300 AND l = 'b8' GROUP BY l;
SELECT lower(s) AS l, count(), sum(id) FROM t_06316 WHERE id < 300 AND l = 'b8' GROUP BY l SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

SELECT id, id < 5 AS c FROM t_06316 PREWHERE c ORDER BY id;
SELECT id, id < 5 AS c FROM t_06316 WHERE c ORDER BY id SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- A step evaluates its functions with the settings of the query.
SELECT count() FROM t_06316 PREWHERE if(id = 0, 0, intDiv(10, id)) > 1 SETTINGS short_circuit_function_evaluation = 'enable';
SELECT count() FROM t_06316 WHERE if(id = 0, 0, intDiv(10, id)) > 1
SETTINGS short_circuit_function_evaluation = 'enable', optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- The scan drops no row before a function that depends on the rows it sees.
DROP TABLE IF EXISTS t_06316_rows;
CREATE TABLE t_06316_rows (id UInt64) ENGINE = File(Vortex);
INSERT INTO t_06316_rows VALUES (0), (1), (2), (3);
SELECT groupArray(id) FROM t_06316_rows PREWHERE rowNumberInBlock() = 0 AND id > 0;
DROP TABLE t_06316_rows;

-- A condition is not moved to PREWHERE before a default that depends on the rows of its block.
INSERT INTO FUNCTION file(currentDatabase() || '_06316_rows.vortex') SELECT number AS id FROM numbers(4) SETTINGS engine_file_truncate_on_insert = 1;
SELECT groupArray((id, d)) FROM file(currentDatabase() || '_06316_rows.vortex', Vortex, 'id UInt64, d UInt64 DEFAULT rowNumberInBlock()')
WHERE id % 2 = 1 SETTINGS max_threads = 1;

-- A subcolumn of a column with a dot in its name is read from that column.
DROP TABLE IF EXISTS t_06316_dotted;
CREATE TABLE t_06316_dotted (a UInt8, `a.b` Tuple(c UInt64)) ENGINE = File(Vortex);
INSERT INTO t_06316_dotted VALUES (7, (42)), (8, (99));
SELECT `a.b.c` FROM t_06316_dotted ORDER BY `a.b.c`;
SELECT a, `a.b.c` FROM t_06316_dotted WHERE `a.b.c` > 50;
DROP TABLE t_06316_dotted;

-- The rows the filter removes are removed from the marks of the omitted values too, which fill the default column.
SET engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06316.vortex') SELECT id, s FROM t_06316;
SELECT count(), sum(d) FROM file(currentDatabase() || '_06316.vortex', Vortex, 'id UInt32, s String, d UInt32 DEFAULT id * 2')
WHERE id >= 100 AND lower(s) = 'a3';
SELECT count(), sum(d) FROM file(currentDatabase() || '_06316.vortex', Vortex, 'id UInt32, s String, d UInt32 DEFAULT id * 2')
WHERE id >= 100 AND lower(s) = 'a3' SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

-- The conditions the scan applies exactly are not evaluated again; `lower(s) = 'a1'` is, on the 100 rows with `id < 100`.
SELECT count() FROM t_06316 PREWHERE id < 100 AND s = 'a1' SETTINGS log_comment = '06316_exact' FORMAT Null;
SELECT count() FROM t_06316 PREWHERE id < 100 AND lower(s) = 'a1' SETTINGS log_comment = '06316_residual' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['VortexPrewhereConjunctsPushed'], ProfileEvents['VortexPrewhereStepRows'] FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('06316_exact', '06316_residual') AND type = 'QueryFinish'
ORDER BY log_comment;

-- Vortex reads the strings to get their sizes, so `notEmpty(s)` is not rewritten to `s.size` and stays in PREWHERE.
SELECT countIf(explain ILIKE '%Prewhere filter column:%notEmpty(s)%'), countIf(explain ILIKE '%s.size%')
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM t_06316 WHERE notEmpty(s)
    SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1);

DROP ROW POLICY IF EXISTS p_06316 ON t_06316;
CREATE ROW POLICY p_06316 ON t_06316 USING id % 3 != 0 AND lower(s) != 'a5' TO ALL;
SELECT count(), sum(id) FROM t_06316 WHERE n = 2;
SELECT count(), sum(id) FROM t_06316 WHERE n = 2 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;
DROP ROW POLICY p_06316 ON t_06316;
SELECT count(), sum(id) FROM t_06316 WHERE id % 3 != 0 AND lower(s) != 'a5' AND n = 2 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0;

DROP TABLE t_06316;
