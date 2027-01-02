-- The fill values of a Float32 or BFloat16 key are computed in Float64 and narrowed when stored. A generated row must
-- store a value that differs from its neighbours and lies before TO and the staleness border, as the column stores it.

SELECT 'next row', groupArray(a) FROM (SELECT * FROM values('a Float32', (0.1), (0.2)) ORDER BY a WITH FILL STEP 0.1);
SELECT 'next row 1', groupArray(a) FROM (SELECT * FROM values('a Float32', (0), (1)) ORDER BY a WITH FILL STEP 0.1);
SELECT 'next row later key', groupArray((a, b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (0.1, 5), (0.2, 1), (0.2, 3)) ORDER BY a WITH FILL STEP 0.1, b WITH FILL);
SELECT 'next row to', groupArray(a) FROM (SELECT * FROM values('a Float32', (0.1)) ORDER BY a WITH FILL FROM 0 TO 0.3 STEP 0.1);
SELECT 'to', groupArray(a) FROM (SELECT * FROM values('a Float32', (5)) WHERE a < 0 ORDER BY a WITH FILL FROM 0 TO 1 STEP 0.1);
SELECT 'desc', groupArray(a) FROM (SELECT * FROM values('a Float32', (0.2), (0.1)) ORDER BY a DESC WITH FILL STEP -0.1);
SELECT 'nullable', groupArray(a) FROM (SELECT * FROM values('a Nullable(Float32)', (0.1), (0.2)) ORDER BY a WITH FILL STEP 0.1);
SELECT 'long', groupArray(a) FROM (SELECT * FROM (SELECT * FROM values('a Float32', (95), (100)) ORDER BY a WITH FILL FROM 0 STEP 0.1) WHERE a > 99.35);

-- A step below the precision of the column generates each value the column can hold once.
SELECT 'below precision', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a Float32', (100000000), (100000016)) ORDER BY a WITH FILL STEP 1);
SELECT 'step 7', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a Float32', (100000000), (100000064)) ORDER BY a WITH FILL STEP 7);
SELECT 'epoch', count(), uniqExact(a) FROM (SELECT * FROM values('a Float32', (1700000000), (1700003600)) ORDER BY a WITH FILL STEP 60);
SELECT 'tiny step', groupArray(a) FROM (SELECT * FROM values('a Float32', (1), (1.0000001)) ORDER BY a WITH FILL STEP 1e-15 LIMIT 5);

-- Near zero: the subnormals are reached one by one, or the filling stops when the step is too small to reach the next one.
SELECT 'subnormal', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a Float32', (0), (1e-44)) ORDER BY a WITH FILL STEP 1e-47 LIMIT 20);
SELECT 'subnormal stop', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a Float32', (0), (1e-44)) ORDER BY a WITH FILL STEP 1e-70 LIMIT 20);
SELECT 'bf16 subnormal', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a BFloat16', (0), (1e-39)) ORDER BY a WITH FILL STEP 1e-47 LIMIT 20);
SELECT 'bf16 subnormal stop', groupArray(toFloat64(a)) FROM (SELECT * FROM values('a BFloat16', (0), (1e-39)) ORDER BY a WITH FILL STEP 1e-70 LIMIT 20);

SELECT 'bf16', groupArray(a) FROM (SELECT * FROM values('a BFloat16', (1), (1.0078125)) ORDER BY a WITH FILL STEP 0.001);
SELECT 'bf16 to', groupArray(a) FROM (SELECT * FROM values('a BFloat16', (5)) WHERE a < 0 ORDER BY a WITH FILL FROM 0 TO 1 STEP 0.1);

-- A later fill key.
SELECT 'later key to', groupArray((a, b)) FROM (
    SELECT * FROM values('a Int64, b Float32', (1, 0), (2, 0)) ORDER BY a WITH FILL, b WITH FILL FROM 0 TO 1 STEP 0.1);
SELECT 'later key below precision', groupArray((a, toFloat64(b))) FROM (
    SELECT * FROM values('a Int64, b Float32', (1, 1e8), (2, 1e8)) ORDER BY a WITH FILL, b WITH FILL FROM 100000000 TO 100000016 STEP 1);

-- The last value stored before TO or the staleness border gets all values of the later keys, also when the Float64
-- step that reached it is at or past the border.
SELECT 'later keys at to', groupArray((toFloat64(a), b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (0.1, 0)) ORDER BY a WITH FILL TO 0.7 STEP 0.1, b WITH FILL FROM 0 TO 3) WHERE a > 0.65;
SELECT 'later keys at to, step on to', groupArray((toFloat64(a), b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (5, 2)) ORDER BY a WITH FILL FROM 0 TO 0.7 STEP 0.1, b WITH FILL FROM 0 TO 3) WHERE a > 0.65 AND a < 1;
SELECT 'later keys at to, desc', groupArray((toFloat64(a), b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (-5, 2)) ORDER BY a DESC WITH FILL FROM 0.5 TO 0.4 STEP -0.1, b WITH FILL FROM 0 TO 3) WHERE a > 0;
SELECT 'later keys at staleness', groupArray((toFloat64(a), b)) FROM (
    SELECT * FROM values('a BFloat16, b Int64', (0.1, 0)) ORDER BY a WITH FILL STEP 0.1 STALENESS 0.3, b WITH FILL FROM 0 TO 3) WHERE a > 0.35;

-- Staleness.
SELECT 'staleness', groupArray(a) FROM (SELECT * FROM values('a Float32', (0.1), (0.2), (0.5)) ORDER BY a WITH FILL STEP 0.1 STALENESS 0.95);
SELECT 'staleness jump', groupArray(a) FROM (SELECT * FROM values('a Float32', (0.1), (0.5)) ORDER BY a WITH FILL STEP 0.1 STALENESS 0.15);
SELECT 'staleness two keys', groupArray((a, b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (0.1, 1), (0.2, 3)) ORDER BY a WITH FILL STEP 0.1 STALENESS 0.95, b WITH FILL FROM 0 TO 4);
SELECT 'staleness jump two keys', groupArray((a, b)) FROM (
    SELECT * FROM values('a Float32, b Int64', (0.1, 1), (0.5, 3)) ORDER BY a WITH FILL STEP 0.1 STALENESS 0.15, b WITH FILL FROM 0 TO 4);

SELECT 'sorting prefix', groupArray((g, a)) FROM (
    SELECT * FROM values('g Int64, a Float32', (1, 0.1), (1, 0.2), (2, 0.1), (2, 0.2)) ORDER BY g, a WITH FILL STEP 0.1)
SETTINGS use_with_fill_by_sorting_prefix = 1;

-- Float64 is not narrowed.
SELECT 'float64', groupArray(a) FROM (SELECT * FROM values('a Float64', (0.1), (0.2)) ORDER BY a WITH FILL STEP 0.1);
SELECT 'float64 to', groupArray(a) FROM (SELECT * FROM values('a Float64', (5)) WHERE a < 0 ORDER BY a WITH FILL FROM 0 TO 1 STEP 0.1);
