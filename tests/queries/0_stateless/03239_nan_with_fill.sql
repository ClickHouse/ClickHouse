SELECT nan ORDER BY 1 WITH FILL;
SELECT -nan ORDER BY 1 WITH FILL;
SELECT 0./0. ORDER BY 1 WITH FILL;
SELECT 1 ORDER BY nan WITH FILL FROM 1;

CREATE TABLE t0 (c0 Float32) ENGINE = Memory();
INSERT INTO TABLE t0 (c0) VALUES (1),(inf),(2);
SELECT 1 FROM t0 ORDER BY t0.c0 WITH FILL;
DROP TABLE t0;

CREATE TABLE t0 (c0 Float64) ENGINE = Memory();
INSERT INTO TABLE t0 (c0) VALUES (-inf),(1),(2);
SELECT c0 FROM t0 ORDER BY t0.c0 WITH FILL;
DROP TABLE t0;

CREATE TABLE t0 (c0 Float64) ENGINE = Memory();
INSERT INTO TABLE t0 (c0) VALUES (inf),(1),(2);
SELECT c0 FROM t0 ORDER BY t0.c0 DESC WITH FILL;
DROP TABLE t0;

-- Rows up to TO are generated before a NaN or an infinity.
SELECT arrayJoin([0., inf]) AS x ORDER BY x WITH FILL TO 3;
SELECT arrayJoin([0., nan]) AS x ORDER BY x WITH FILL TO 3;
SELECT toFloat32(arrayJoin([0., inf])) AS x ORDER BY x WITH FILL TO 3;
SELECT arrayJoin([0., -inf]) AS x ORDER BY x DESC WITH FILL TO -3;
SELECT arrayJoin([0., 5., inf, nan]) AS x ORDER BY x WITH FILL TO 7;
SELECT x FROM (SELECT arrayJoin([inf]) AS x) ORDER BY x WITH FILL FROM 0 TO 3;
SELECT a, b FROM (SELECT arrayJoin([(1, 0.), (1, inf), (2, 0.)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a WITH FILL, b WITH FILL TO 3;
SELECT a, b FROM (SELECT arrayJoin([(1, 0.), (2, inf)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a WITH FILL, b WITH FILL FROM 0 TO 3;
SELECT arrayJoin([0., inf]) AS x ORDER BY x WITH FILL TO 5 STALENESS 3;
SELECT arrayJoin([0., nan]) AS x ORDER BY x WITH FILL STALENESS 3;
SELECT x FROM (SELECT arrayJoin([0., inf]) AS x ORDER BY x WITH FILL TO 3) ORDER BY x SETTINGS optimize_sorting_by_input_stream_properties = 1;
SELECT x, y FROM (SELECT arrayJoin([0., inf]) AS x, 1 AS y) ORDER BY x WITH FILL TO 3 INTERPOLATE (y AS y + 1);

-- An infinity followed by a NaN under STALENESS: no rows are generated between them.
SELECT arrayJoin([0., inf, nan]) AS x ORDER BY x WITH FILL STALENESS 3;
SELECT arrayJoin([0., inf, nan]) AS x ORDER BY x WITH FILL STEP 1e6 STALENESS 3e6;

-- NaN sorts first under NULLS FIRST.
SELECT arraySort(groupArray(x)) FROM (SELECT arrayJoin([0., nan]) AS x ORDER BY x NULLS FIRST WITH FILL FROM -1 TO 3);

-- A non-finite value in an earlier fill key does not move the rows of the later key after it.
SELECT a, b FROM (SELECT arrayJoin([(nan, 0), (5., 0)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a DESC NULLS FIRST WITH FILL, b WITH FILL TO 3;
-- (inf, 1), (inf, 2) and (0, 1), (0, 2) are intentionally absent: the cursor never lands on a value off the step grid,
-- as in 03266_with_fill_staleness_cases.
SELECT a, b FROM (SELECT arrayJoin([(0., 0), (inf, 0)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a WITH FILL, b WITH FILL TO 3;
SELECT a, b FROM (SELECT arrayJoin([(-inf, 0), (0., 0)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a WITH FILL, b WITH FILL TO 3;

-- Under STALENESS, a non-finite middle key does not generate the exclusive TO of the last key.
SELECT a, b, c FROM (SELECT arrayJoin([(0, 0., 0), (0, inf, 0)]) AS t, t.1 AS a, t.2 AS b, t.3 AS c) ORDER BY a WITH FILL STALENESS 2, b WITH FILL, c WITH FILL TO 1;
SELECT a, b, c FROM (SELECT arrayJoin([(0, 0., 0), (0, nan, 0)]) AS t, t.1 AS a, t.2 AS b, t.3 AS c) ORDER BY a WITH FILL STALENESS 2, b WITH FILL, c WITH FILL TO 1;
SELECT a, b, c FROM (SELECT arrayJoin([(0, 0., 0), (0, -inf, 0)]) AS t, t.1 AS a, t.2 AS b, t.3 AS c) ORDER BY a WITH FILL STALENESS 2, b DESC WITH FILL, c WITH FILL TO 1;
SELECT a, b, c FROM (SELECT arrayJoin([(0, 0., 0), (0, inf, 0), (1, 0., 0)]) AS t, t.1 AS a, t.2 AS b, t.3 AS c) ORDER BY a WITH FILL STALENESS 2, b WITH FILL, c WITH FILL TO 1;

-- NaN fills like the infinity at its end of the sort order, whatever the NULLS order.
SELECT arrayJoin([0., nan]) AS x ORDER BY x DESC WITH FILL TO -1;
SELECT arrayJoin([2., nan]) AS x ORDER BY x DESC WITH FILL TO -1;
SELECT toFloat32(arrayJoin([2., nan])) AS x ORDER BY x DESC WITH FILL TO -1;
SELECT arrayJoin([nan, 2.]) AS x ORDER BY x ASC NULLS FIRST WITH FILL FROM 0;
SELECT arrayJoin([-inf, nan, 0., 2., inf]) AS x ORDER BY x ASC NULLS FIRST WITH FILL FROM -1 TO 4;
SELECT * FROM values('a Int64, b Float64', (0, 3), (1, 3), (1, nan), (2, 0)) ORDER BY a WITH FILL, b DESC WITH FILL;
SELECT * FROM values('a Int64, b Float64', (0, 3), (1, 3), (1, nan), (2, 0)) ORDER BY a WITH FILL, b ASC NULLS FIRST WITH FILL;
SELECT * FROM values('a Int64, b Int64, c Float64', (1, 1, 0), (1, 0, nan)) ORDER BY a WITH FILL, b DESC WITH FILL, c ASC NULLS FIRST WITH FILL FROM 0 TO 3;
SELECT * FROM values('a Int64, b Float64, c Int64', (1, 1, 0), (2, nan, 5)) ORDER BY a WITH FILL, b ASC NULLS FIRST WITH FILL FROM 0, c WITH FILL FROM 0;
SELECT a, b FROM (SELECT arrayJoin([(nan, 0)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a DESC WITH FILL TO -1, b WITH FILL FROM 5;
-- Nothing is filled after a leading NaN, as after a leading -inf: https://github.com/ClickHouse/ClickHouse/issues/135728
SELECT a, b FROM (SELECT arrayJoin([(nan, 0), (5., 0)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a ASC NULLS FIRST WITH FILL TO 10, b WITH FILL TO 3;
SELECT a, b FROM (SELECT arrayJoin([(1, 1.), (2, nan)]) AS t, t.1 AS a, t.2 AS b) ORDER BY a WITH FILL STALENESS 2, b NULLS FIRST WITH FILL FROM 0;
SELECT * FROM values('a Int64, b Float64', (1, nan), (3, 0)) ORDER BY a WITH FILL FROM 0, b DESC WITH FILL FROM 1;
SELECT * FROM values('a Int64, b Float64, c Int64', (0, 0, 0), (1, nan, 4)) ORDER BY a WITH FILL, b DESC NULLS FIRST WITH FILL FROM -3, c WITH FILL FROM 1;
