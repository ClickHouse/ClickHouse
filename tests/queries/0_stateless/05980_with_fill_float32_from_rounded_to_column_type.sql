-- A literal `FROM` of a `Float32` or `BFloat16` fill key is rounded to the column type, like `FROM toFloat32(...)`:
-- a `FROM` that rounds onto a value of the data does not emit that value twice, and later keys are filled from it.

SELECT 'Float32';
SELECT * FROM values('a Float32', (0.3), (0.5)) ORDER BY a WITH FILL FROM 0.3 STEP 0.1;

SELECT 'BFloat16';
SELECT * FROM values('a BFloat16', (0.3), (0.5)) ORDER BY a WITH FILL FROM 0.3 STEP 0.1;

SELECT 'Nullable(Float32)';
SELECT * FROM values('a Nullable(Float32)', (0.3), (0.5)) ORDER BY a WITH FILL FROM 0.3 STEP 0.1;

SELECT 'DESC';
SELECT * FROM values('a Float32', (0.7), (0.3)) ORDER BY a DESC WITH FILL FROM 0.7 STEP -0.2;

SELECT 'a later key without FROM';
SELECT * FROM values('a Float32, b Int64', (0.3, 1), (0.3, 3)) ORDER BY a WITH FILL FROM 0.3, b WITH FILL;

SELECT 'a later key with FROM';
SELECT * FROM values('a Int64, b Float32', (1, 0.3), (2, 0.3)) ORDER BY a WITH FILL, b WITH FILL FROM 0.3 STEP 0.1;

SELECT 'sorting prefix';
SELECT * FROM values('g Int64, a Float32', (1, 0.3), (1, 0.5), (2, 0.3)) ORDER BY g, a WITH FILL FROM 0.3 STEP 0.1
SETTINGS use_with_fill_by_sorting_prefix = 1;

SELECT 'an integer FROM';
SELECT * FROM values('a Float32', (16777216), (16777220)) ORDER BY a WITH FILL FROM 16777217 STEP 2;

SELECT 'Float64';
SELECT * FROM values('a Float64', (0.3), (0.5)) ORDER BY a WITH FILL FROM 0.3 STEP 0.1;

SELECT 'the fill steps from the rounded FROM';
SELECT
    (SELECT groupArray(a) FROM (SELECT toFloat32(number) AS a FROM numbers(0) ORDER BY a WITH FILL FROM 0.3 TO 1 STEP 0.1))
    = (SELECT groupArray(a) FROM (SELECT toFloat32(number) AS a FROM numbers(0) ORDER BY a WITH FILL FROM toFloat32(0.3) TO 1 STEP 0.1));

SELECT 'a FROM out of the range of the column type';
SELECT * FROM values('a Float32', (1)) ORDER BY a WITH FILL FROM -1e39 STEP 1e38; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT * FROM values('a BFloat16', (1)) ORDER BY a WITH FILL FROM -1e39 STEP 1e38; -- { serverError ARGUMENT_OUT_OF_BOUND }
