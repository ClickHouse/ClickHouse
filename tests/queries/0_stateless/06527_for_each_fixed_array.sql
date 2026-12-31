SET allow_experimental_fixed_array_type = 1;

-- The combinator `-ForEach` aggregates each position of `FixedArray`. The result is an `Array`.
DROP TABLE IF EXISTS vectors;
CREATE TABLE vectors (k UInt8, x FixedArray(3, Float32), y Array(Float32), m FixedArray(2, FixedArray(2, UInt8))) ENGINE = MergeTree ORDER BY k;
INSERT INTO vectors SELECT number % 3, [number, number * 2, 1], [number, 1, number], [[number, 1], [2, number]] FROM numbers(10);

SELECT sumForEach(x) AS s, toTypeName(s), avgForEach(x), maxForEach(x), countForEach(x) FROM vectors;
SELECT k, sumForEach(x), sumForEachIf(x, y[1] > 4), covarPopForEach(x, y) FROM vectors GROUP BY k ORDER BY k;
SELECT groupArrayForEach(m) FROM (SELECT m FROM vectors ORDER BY k, y LIMIT 3);
SELECT sumForEach(x) FROM vectors WHERE k > 5;

-- States, windows and tuples.
SELECT sumForEachMerge(s) FROM (SELECT sumForEachState(x) AS s FROM vectors GROUP BY k);
SELECT y[1] AS i, sumForEach(x) OVER (ORDER BY y[1] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM vectors ORDER BY i LIMIT 3;

-- The same as for `Array`.
SELECT sumForEach(x) = sumForEach(x::Array(Float32)), uniqForEach(x) = uniqForEach(x::Array(Float32)) FROM vectors;

DROP TABLE vectors;
