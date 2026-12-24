-- A function with a fixed result type returned the default value instead of `NULL` for the `NULL` rows of a `Dynamic`
-- column that stores only `LowCardinality` values.
DROP TABLE IF EXISTS t_dynamic_lc;
CREATE TABLE t_dynamic_lc (id UInt8, d Dynamic) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dynamic_lc SELECT number, if(number = 1, NULL, CAST(toLowCardinality('x' || number), 'Dynamic')) FROM numbers(3);

SELECT id, dynamicType(d), length(d), upper(d), concat(d, 'q'), d = 'x0' FROM t_dynamic_lc ORDER BY id;
SELECT count(length(d)), avg(length(d)) FROM t_dynamic_lc;
SELECT id FROM t_dynamic_lc WHERE NOT (d = 'x0') ORDER BY id;
SELECT id FROM t_dynamic_lc WHERE length(d) IS NULL ORDER BY id;

DROP TABLE t_dynamic_lc;

SELECT 'Nullable dictionary';
SELECT length(d), upper(d)
FROM (SELECT arrayJoin([CAST(CAST('x', 'LowCardinality(Nullable(String))'), 'Dynamic'), CAST(NULL, 'Dynamic')]) AS d);

SELECT 'FixedString';
SELECT length(d), upper(d)
FROM (SELECT arrayJoin([CAST(NULL, 'Dynamic'), CAST(CAST('xy', 'LowCardinality(FixedString(2))'), 'Dynamic')]) AS d);
