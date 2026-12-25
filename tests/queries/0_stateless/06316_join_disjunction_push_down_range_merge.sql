-- The partial filter that `use_join_disjunctions_push_down` extracts for one side of a JOIN can be a disjunction of
-- ranges of one expression. When the union of the ranges has no gap, it is pushed down as one range instead. Every
-- query runs with the push-down on and off: the results must be the same.

SET explain_query_plan_default = 'legacy';
SET enable_join_runtime_filters = 0;
SET optimize_move_to_prewhere = 1;
SET query_plan_optimize_prewhere = 1;
SET query_plan_propagate_predicate_across_join = 0;
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS facts;
DROP TABLE IF EXISTS dims;
DROP TABLE IF EXISTS floats;
DROP TABLE IF EXISTS arrays;

CREATE TABLE facts
(
    k UInt32,
    d Nullable(Decimal(7, 2)),
    i Int64,
    f Float64,
    s String,
    fs FixedString(3),
    dt Date,
    ls LowCardinality(String),
    f32 Float32,
    big Decimal(76, 70)
)
ENGINE = MergeTree ORDER BY k;
CREATE TABLE dims (k UInt32, c String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE floats (k UInt32, f Float64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE arrays (k UInt32, ax Int64, arr Array(UInt8)) ENGINE = MergeTree ORDER BY k;

INSERT INTO facts SELECT
    number,
    if(number % 17 = 0, NULL, toDecimal32((number % 400) - 100 + (number % 4) / 4, 2)),
    toInt64(number % 300) - 50,
    if(number % 101 = 0, nan, (number % 300) / 4 - 20),
    toString(number % 50),
    leftPad(toString(number % 50), 3, '0'),
    toDate('2020-01-01') + number % 60,
    toString(number % 50),
    toFloat32((number % 300) / 4 - 20),
    toDecimal256((number % 7) - 3, 70)
FROM numbers(10000);
INSERT INTO dims SELECT number, ['a', 'b', 'c'][number % 3 + 1] FROM numbers(10000);
INSERT INTO floats SELECT number, [0.1, 0.5, 0.05, 1, 2][number % 5 + 1] FROM numbers(30);
INSERT INTO arrays SELECT number, toInt64(number % 40) - 5, [number % 3, number % 5] FROM numbers(1000);

-- The plans: one range for overlapping ranges with integer and with float constants; the disjunction stays with a gap
-- and with an integer constant out of the range of the decimal column.
SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND d BETWEEN 0 AND 20) OR (c = 'b' AND d BETWEEN 10 AND 50) OR (c = 'c' AND d BETWEEN 40 AND 60)
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.d, %';

SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND d BETWEEN 10.5 AND 20.25) OR (c = 'b' AND d BETWEEN 20.25 AND 30.75)
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.d, %';

SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 20 AND 30)
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.d, %';

SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND d > 30000000) OR (c = 'b' AND d > 0)
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.d, %';

SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND s BETWEEN '1' AND '3') OR (c = 'b' AND s BETWEEN '2' AND '4')
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.s, %';

SELECT trimLeft(explain) FROM (
    EXPLAIN actions = 1
    SELECT count() FROM facts JOIN dims USING (k)
    WHERE (c = 'a' AND ls BETWEEN '1' AND '3') OR (c = 'b' AND ls BETWEEN '2' AND '4')
    SETTINGS use_join_disjunctions_push_down = 1
) WHERE explain LIKE '%Prewhere filter column%' AND explain LIKE '%.ls, %';

SELECT 'overlap', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 20) OR (c = 'b' AND d BETWEEN 10 AND 50) OR (c = 'c' AND d BETWEEN 40 AND 60)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'overlap', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 20) OR (c = 'b' AND d BETWEEN 10 AND 50) OR (c = 'c' AND d BETWEEN 40 AND 60)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'touching closed', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 10 AND 20)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'touching closed', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 10 AND 20)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'touching half open', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 0 AND d < 10) OR (c = 'b' AND d >= 10 AND d <= 20)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'touching half open', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 0 AND d < 10) OR (c = 'b' AND d >= 10 AND d <= 20)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'touching open', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d > 0 AND d < 10) OR (c = 'b' AND d > 10 AND d < 20)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'touching open', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d > 0 AND d < 10) OR (c = 'b' AND d > 10 AND d < 20)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'gap', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 20 AND 30)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'gap', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 20 AND 30)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'gap closed by a third range', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 20 AND 30) OR (c = 'c' AND d BETWEEN 5 AND 25)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'gap closed by a third range', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 10) OR (c = 'b' AND d BETWEEN 20 AND 30) OR (c = 'c' AND d BETWEEN 5 AND 25)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'one side unbounded', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d < 5) OR (c = 'b' AND d BETWEEN 3 AND 9)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'one side unbounded', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d < 5) OR (c = 'b' AND d BETWEEN 3 AND 9)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'both sides unbounded', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d < 5) OR (c = 'b' AND d > 3)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'both sides unbounded', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d < 5) OR (c = 'b' AND d > 3)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'two bounds on one side', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 0 AND d >= 2 AND d <= 10) OR (c = 'b' AND d BETWEEN 1 AND 20)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'two bounds on one side', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 0 AND d >= 2 AND d <= 10) OR (c = 'b' AND d BETWEEN 1 AND 20)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'empty disjunct', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 30 AND d <= 10) OR (c = 'b' AND d BETWEEN 1 AND 20)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'empty disjunct', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d >= 30 AND d <= 10) OR (c = 'b' AND d BETWEEN 1 AND 20)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'constant on the left', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND 5 <= i AND 20 >= i) OR (c = 'b' AND i >= 15 AND i <= 30)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'constant on the left', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND 5 <= i AND 20 >= i) OR (c = 'b' AND i >= 15 AND i <= 30)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'signed and unsigned constants', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND i BETWEEN -5 AND 300) OR (c = 'b' AND i >= 100 AND i <= 18446744073709551615)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'signed and unsigned constants', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND i BETWEEN -5 AND 300) OR (c = 'b' AND i >= 100 AND i <= 18446744073709551615)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'expression', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND i % 7 BETWEEN 0 AND 3) OR (c = 'b' AND i % 7 BETWEEN 2 AND 5)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'expression', count(), sum(d) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND i % 7 BETWEEN 0 AND 3) OR (c = 'b' AND i % 7 BETWEEN 2 AND 5)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'float constants', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 10.5 AND 20.25) OR (c = 'b' AND d BETWEEN 20.25 AND 30.75)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'float constants', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 10.5 AND 20.25) OR (c = 'b' AND d BETWEEN 20.25 AND 30.75)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'mixed constant types', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 10 AND 20.5) OR (c = 'b' AND d BETWEEN 20 AND 30)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'mixed constant types', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 10 AND 20.5) OR (c = 'b' AND d BETWEEN 20 AND 30)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'decimal constants', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN toDecimal32(1.5, 2) AND toDecimal32(10, 2)) OR (c = 'b' AND d BETWEEN toDecimal32(5, 2) AND toDecimal32(20, 2))
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'decimal constants', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN toDecimal32(1.5, 2) AND toDecimal32(10, 2)) OR (c = 'b' AND d BETWEEN toDecimal32(5, 2) AND toDecimal32(20, 2))
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'float column with NaN', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f BETWEEN 0 AND 10) OR (c = 'b' AND f BETWEEN 5 AND 15)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'float column with NaN', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f BETWEEN 0 AND 10) OR (c = 'b' AND f BETWEEN 5 AND 15)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'NaN constant', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f BETWEEN 0 AND nan) OR (c = 'b' AND f BETWEEN 5 AND 15)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'NaN constant', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f BETWEEN 0 AND nan) OR (c = 'b' AND f BETWEEN 5 AND 15)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'Float32 column', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f32 BETWEEN 0.5 AND 10.5) OR (c = 'b' AND f32 BETWEEN 5.25 AND 15.75)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'Float32 column', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND f32 BETWEEN 0.5 AND 10.5) OR (c = 'b' AND f32 BETWEEN 5.25 AND 15.75)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND s BETWEEN '1' AND '3') OR (c = 'b' AND s BETWEEN '2' AND '4')
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND s BETWEEN '1' AND '3') OR (c = 'b' AND s BETWEEN '2' AND '4')
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'low cardinality strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND ls BETWEEN '1' AND '3') OR (c = 'b' AND ls BETWEEN '2' AND '4')
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'low cardinality strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND ls BETWEEN '1' AND '3') OR (c = 'b' AND ls BETWEEN '2' AND '4')
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'fixed strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND fs BETWEEN '001' AND '010') OR (c = 'b' AND fs BETWEEN '005' AND '020')
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'fixed strings', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND fs BETWEEN '001' AND '010') OR (c = 'b' AND fs BETWEEN '005' AND '020')
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'dates', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND dt BETWEEN '2020-01-05' AND '2020-01-20') OR (c = 'b' AND dt BETWEEN '2020-1-15' AND '2020-02-10')
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'dates', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND dt BETWEEN '2020-01-05' AND '2020-01-20') OR (c = 'b' AND dt BETWEEN '2020-1-15' AND '2020-02-10')
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'two columns in a disjunct', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 20 AND i > 5) OR (c = 'b' AND d BETWEEN 10 AND 30)
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'two columns in a disjunct', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND d BETWEEN 0 AND 20 AND i > 5) OR (c = 'b' AND d BETWEEN 10 AND 30)
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'two disjunctions', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE ((c = 'a' AND d BETWEEN 0 AND 20) OR (c = 'b' AND d BETWEEN 10 AND 50))
    AND ((c = 'a' AND i BETWEEN 0 AND 100) OR (c = 'b' AND i BETWEEN 50 AND 200))
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'two disjunctions', count(), sum(i) FROM facts JOIN dims USING (k)
WHERE ((c = 'a' AND d BETWEEN 0 AND 20) OR (c = 'b' AND d BETWEEN 10 AND 50))
    AND ((c = 'a' AND i BETWEEN 0 AND 100) OR (c = 'b' AND i BETWEEN 50 AND 200))
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'float column, decimal lower bounds', count(), sum(k) FROM floats JOIN dims USING (k)
WHERE (c = 'a' AND f > toDecimal128('0.10000000000000000001', 20) AND f <= toDecimal128('1', 20))
    OR (c = 'b' AND f >= toDecimal128('0.10000000000000000002', 20) AND f <= toDecimal128('1', 20))
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'float column, decimal lower bounds', count(), sum(k) FROM floats JOIN dims USING (k)
WHERE (c = 'a' AND f > toDecimal128('0.10000000000000000001', 20) AND f <= toDecimal128('1', 20))
    OR (c = 'b' AND f >= toDecimal128('0.10000000000000000002', 20) AND f <= toDecimal128('1', 20))
SETTINGS use_join_disjunctions_push_down = 0;

SELECT 'float column, decimal upper bounds', count(), sum(k) FROM floats JOIN dims USING (k)
WHERE (c = 'a' AND f >= toDecimal128('0', 20) AND f <= toDecimal128('0.10000000000000000001', 20))
    OR (c = 'b' AND f >= toDecimal128('0', 20) AND f < toDecimal128('0.10000000000000000002', 20))
SETTINGS use_join_disjunctions_push_down = 1;
SELECT 'float column, decimal upper bounds', count(), sum(k) FROM floats JOIN dims USING (k)
WHERE (c = 'a' AND f >= toDecimal128('0', 20) AND f <= toDecimal128('0.10000000000000000001', 20))
    OR (c = 'b' AND f >= toDecimal128('0', 20) AND f < toDecimal128('0.10000000000000000002', 20))
SETTINGS use_join_disjunctions_push_down = 0;

-- Without the overflow check, an integer out of the range of the decimal column wraps when it is brought to the
-- decimal's scale: the disjunction must stay as it is.
SELECT 'integer out of the decimal range', count(), sum(k) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND big > 10000000) OR (c = 'b' AND big > 1)
SETTINGS use_join_disjunctions_push_down = 1, decimal_check_overflow = 0;
SELECT 'integer out of the decimal range', count(), sum(k) FROM facts JOIN dims USING (k)
WHERE (c = 'a' AND big > 10000000) OR (c = 'b' AND big > 1)
SETTINGS use_join_disjunctions_push_down = 0, decimal_check_overflow = 0;

SELECT 'array join', count(), sum(ax) FROM arrays ARRAY JOIN arr AS e
WHERE (e = 1 AND ax BETWEEN 0 AND 10) OR (e = 2 AND ax BETWEEN 5 AND 20)
SETTINGS query_plan_filter_push_down = 1;
SELECT 'array join', count(), sum(ax) FROM arrays ARRAY JOIN arr AS e
WHERE (e = 1 AND ax BETWEEN 0 AND 10) OR (e = 2 AND ax BETWEEN 5 AND 20)
SETTINGS query_plan_filter_push_down = 0;

DROP TABLE arrays;
DROP TABLE floats;
DROP TABLE facts;
DROP TABLE dims;
