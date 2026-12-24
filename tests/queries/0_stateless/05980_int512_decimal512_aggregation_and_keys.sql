-- The 512-bit types in aggregate functions and as keys of `GROUP BY`, `DISTINCT`, `ORDER BY`, `IN`, `JOIN`, `LIMIT BY` and `WITH FILL`.

-- The names of the columns in the `Vertical` format are not cut, so that the output is easy to read.
SET output_format_pretty_max_column_name_width_cut_to = 0;

DROP TABLE IF EXISTS t_wide;
CREATE TABLE t_wide (id UInt32, i Int512, u UInt512, d Decimal(153, 100), ni Nullable(Int512), nd Nullable(Decimal512(100))) ENGINE = Memory;

-- Values far outside of 256 bits, so that nothing can be done in a narrower type.
INSERT INTO t_wide
SELECT
    number,
    (bitShiftLeft(toInt512(1), 400) + number % 5) * if(number % 2 = 0, 1, -1),
    bitShiftLeft(toUInt512(1), 500) + number % 7,
    CAST(concat(toString(number % 3), '.', repeat('0', 99), '1') AS Decimal(153, 100)),
    if(number % 4 = 0, NULL, bitShiftLeft(toInt512(1), 300) + number % 3),
    if(number % 4 = 1, NULL, CAST(concat('-', toString(number % 2), '.5') AS Decimal512(100)))
FROM numbers(100);

SELECT '-- aggregate functions';
SELECT sum(i) AS s, toTypeName(s), sum(u) AS su, toTypeName(su), sum(d) AS sd, toTypeName(sd) FROM t_wide FORMAT Vertical;
SELECT min(i), max(i), min(u) - bitShiftLeft(toUInt512(1), 500), max(u) - bitShiftLeft(toUInt512(1), 500), min(d), max(d) FROM t_wide FORMAT Vertical;
SELECT avg(u) AS a, toTypeName(a), avg(d) AS ad, toTypeName(ad), any(u) > 0, anyLast(i) != 0 FROM t_wide;
-- The values that `argMin` and `argMax` compare are made unique, so that the result does not depend on the order of rows.
SELECT argMin(id, i * 1000 + id), argMax(id, u * 1000 + id), argMin(u, id) - bitShiftLeft(toUInt512(1), 500), argMax(d, id), toTypeName(argMax(i, id)) FROM t_wide;
SELECT uniq(i), uniqExact(i), uniqExact(u), uniqExact(d), uniqHLL12(i), uniqCombined(u), uniqUpTo(3)(u), count(ni), count(nd), uniqExact(ni) FROM t_wide;
-- More distinct values than the small set of `uniqHLL12` holds.
SELECT uniqHLL12(bitShiftLeft(toUInt512(1), 300) + number) BETWEEN 900 AND 1100, uniqExact(bitShiftLeft(toInt512(1), 300) - number) FROM numbers(1000);
SELECT quantileExact(0.5)(u) - bitShiftLeft(toUInt512(1), 500), quantilesExact(0, 1)(d), median(d), quantileExactLow(d), toTypeName(quantileExact(i)), toTypeName(quantileExact(d)) FROM t_wide;
SELECT arraySort(groupUniqArray(d)), length(groupArray(i)), arraySort(arrayMap(x -> x - bitShiftLeft(toUInt512(1), 500), groupUniqArray(u))), topK(1)(d) FROM t_wide;
SELECT sumMap([id % 2], [d]), sumIf(d, id < 3), sumOrNull(nd), avgOrNull(ni) IS NOT NULL, sumWithOverflow(u) = sum(u), minIf(ni, id > 0) FROM t_wide FORMAT Vertical;
SELECT varPop(d) >= 0, stddevSamp(d) >= 0, toTypeName(varPop(d)), groupBitAnd(u) >= bitShiftLeft(toUInt512(1), 500), groupBitXor(toUInt512(id)), groupBitOr(toUInt512(id)) FROM t_wide;
-- A number and its bitwise complement are different values for the functions that count the hashes of the values.
SELECT uniq(x), uniqHLL12(x), uniqCombined(x), uniqCombined64(x), uniqExact(x) FROM (SELECT arrayJoin([toInt512(5), toInt512(-6), bitShiftLeft(toInt512(1), 400), -bitShiftLeft(toInt512(1), 400) - 1]) AS x);
-- The hashes of the values are a part of the states: they must not depend on the machine or change.
SELECT hex(uniqState(x)), hex(uniqCombined64State(x)) FROM (SELECT arrayJoin([toUInt512(1), bitShiftLeft(toUInt512(1), 300) + 2]) AS x);
-- A function that has a kernel for every pair of types has none for the 512-bit integers.
SELECT avgWeighted(toInt512(1), 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT avgWeighted(1, toUInt512(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT sparkbar(3)(toUInt512(1), 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT sparkbar(3)(toUInt8(1), toInt512(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- States are finalized after a round trip through the binary form.
SELECT finalizeAggregation(s1) = (SELECT sum(d) FROM t_wide), finalizeAggregation(s2) = (SELECT max(i) FROM t_wide), finalizeAggregation(s3)
FROM (SELECT CAST(unhex(hex(sumState(d))), 'AggregateFunction(sum, Decimal(153, 100))') AS s1, maxState(i) AS s2, uniqExactState(u) AS s3 FROM t_wide);
SELECT sum(toInt512(number)) OVER (ORDER BY number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS w, toTypeName(w) FROM numbers(3);

SELECT '-- GROUP BY';
SELECT i, count() FROM t_wide GROUP BY i ORDER BY i;
SELECT u - bitShiftLeft(toUInt512(1), 500) AS k, count(), sum(id) FROM t_wide GROUP BY u ORDER BY u;
SELECT d, count() FROM t_wide GROUP BY d ORDER BY d;
SELECT ni, count() FROM t_wide GROUP BY ni ORDER BY ni NULLS FIRST;
SELECT nd, count() FROM t_wide GROUP BY nd ORDER BY nd NULLS LAST;
SELECT d, ni, count() FROM t_wide GROUP BY d, ni ORDER BY d, ni NULLS FIRST;
SELECT d, id % 2 AS p, count() FROM t_wide GROUP BY d, p WITH ROLLUP ORDER BY d, p, count();
SELECT k - bitShiftLeft(toUInt512(1), 500), count() FROM (SELECT CAST(u AS LowCardinality(UInt512)) AS k FROM t_wide) GROUP BY k ORDER BY k SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT count() FROM (SELECT u FROM t_wide GROUP BY u SETTINGS max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, group_by_two_level_threshold = 1);
SELECT count(), sum(c) FROM (SELECT bitShiftLeft(toUInt512(1), 300) + number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k SETTINGS group_by_two_level_threshold = 100, max_threads = 4);

SELECT '-- DISTINCT and LIMIT BY';
SELECT DISTINCT d FROM t_wide ORDER BY d;
SELECT count() FROM (SELECT DISTINCT i FROM t_wide);
SELECT count() FROM (SELECT DISTINCT u, d FROM t_wide);
SELECT count() FROM (SELECT DISTINCT ni FROM t_wide);
SELECT id, d FROM t_wide ORDER BY id LIMIT 1 BY d;
SELECT countDistinct(u), countDistinct(d, ni) FROM t_wide;

SELECT '-- ORDER BY';
SELECT id, i FROM t_wide ORDER BY i DESC, id LIMIT 3;
SELECT id FROM t_wide ORDER BY u DESC, d, id LIMIT 5;
SELECT id, ni FROM t_wide ORDER BY ni DESC NULLS LAST, id LIMIT 3;
SELECT id, nd FROM t_wide ORDER BY nd NULLS FIRST, id DESC LIMIT 3;
SELECT arrayJoin([toInt512(3), toInt512(-1), toInt512(2)]) AS x ORDER BY x;
SELECT x FROM (SELECT toDecimal512(toString(number % 3), 100) AS x FROM numbers(6)) ORDER BY x DESC LIMIT 2 WITH TIES;
SELECT x FROM (SELECT arrayJoin([toInt512(1), toInt512(4)]) AS x) ORDER BY x WITH FILL;
SELECT x FROM (SELECT arrayJoin([bitShiftLeft(toUInt512(1), 300), bitShiftLeft(toUInt512(1), 300) + 3]) AS x) ORDER BY x WITH FILL STEP 2;

SELECT '-- IN';
SELECT count() FROM t_wide WHERE i IN (bitShiftLeft(toInt512(1), 400), -bitShiftLeft(toInt512(1), 400) - 1);
SELECT count() FROM t_wide WHERE u IN (SELECT u FROM t_wide WHERE id < 2);
SELECT count() FROM t_wide WHERE d IN (CAST(concat('1.', repeat('0', 99), '1') AS Decimal(153, 100)));
SELECT count() FROM t_wide WHERE (d, ni) IN (SELECT d, ni FROM t_wide WHERE id = 1);
SELECT count() FROM t_wide WHERE ni IN (SELECT ni FROM t_wide WHERE id < 4) SETTINGS transform_null_in = 1;
SELECT toInt512(5) IN (5, 6), toUInt512(7) IN (toUInt512(7)), toDecimal512('1.5', 100) IN (1.5), toInt512(5) IN (SELECT toInt512(number) FROM numbers(10));

SELECT '-- JOIN';
SELECT count(), sum(a.id = b.id) FROM t_wide AS a INNER JOIN t_wide AS b ON a.i = b.i;
SELECT count() FROM t_wide AS a INNER JOIN t_wide AS b ON a.u = b.u AND a.d = b.d;
SELECT count() FROM t_wide AS a LEFT JOIN t_wide AS b ON a.ni = b.ni WHERE b.id = 0;
SELECT count() FROM t_wide AS a INNER JOIN (SELECT DISTINCT d FROM t_wide) AS b USING (d);
SELECT count() FROM t_wide AS a INNER JOIN t_wide AS b ON a.u = b.u SETTINGS join_algorithm = 'full_sorting_merge';
SELECT count() FROM t_wide AS a INNER JOIN t_wide AS b ON a.d = b.d SETTINGS join_algorithm = 'grace_hash';
SELECT a.id, b.u - bitShiftLeft(toUInt512(1), 500) FROM t_wide AS a ASOF JOIN t_wide AS b ON a.d = b.d AND a.u >= b.u WHERE a.id < 3 ORDER BY a.id;
SELECT x FROM (SELECT toInt512(1) AS x UNION ALL SELECT toUInt8(2) UNION ALL SELECT toInt256(-3)) ORDER BY x;
SELECT x FROM (SELECT toInt512(number) AS x FROM numbers(3) INTERSECT SELECT toInt512(number + 1) FROM numbers(3)) ORDER BY x;
SELECT x FROM (SELECT toDecimal512(toString(number), 100) AS x FROM numbers(3) EXCEPT SELECT toDecimal512(toString(number + 1), 100) FROM numbers(3)) ORDER BY x;

DROP TABLE t_wide;

SELECT '-- -Map combinator with 512-bit keys';
-- All limbs of -1 are ones, so combining them into the hash of the key wraps around.
SELECT countMap(d), sumMap(map(d, 1)) FROM (SELECT arrayJoin([toDecimal512(-1, 0), toDecimal512(-1, 0), toDecimal512(1, 0)]) AS d);
SELECT countMap(CAST('9223372036854775807', 'Decimal(153, 83)'));
SELECT countMap(i) FROM (SELECT arrayJoin([toInt512(-1), toInt512(-1), toInt512(1)]) AS i);
