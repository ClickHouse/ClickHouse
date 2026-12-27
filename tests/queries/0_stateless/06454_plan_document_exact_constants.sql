-- The text of every NaN is `nan`, but NaN values with other bits are different for `GROUP BY`, `IN` and functions of the bits.
-- A plan document with the text would return other rows than the query, so such a constant has no form in a document.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS t_doc_constants;
CREATE TABLE t_doc_constants (x UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_doc_constants VALUES (0), (1);

SELECT '-- the bits of NaN values';
-- The sign of `0 / 0` depends on the processor, so the test makes the values from their bits.
SELECT count() FROM (SELECT if(x = 0, reinterpretAsFloat64(18444492273895866368), nan) AS k FROM t_doc_constants GROUP BY k);
EXPLAIN plan_document = 1
SELECT count() FROM (SELECT if(x = 0, reinterpretAsFloat64(18444492273895866368), nan) AS k FROM t_doc_constants GROUP BY k); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT if(x = 0, reinterpretAsFloat32(2143289345::UInt32), 0::Float32) FROM t_doc_constants; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT if(x = 0, [reinterpretAsFloat64(9221120237041090561)], [0.]) FROM t_doc_constants; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT arrayMap(v -> if(v = 1, reinterpretAsFloat64(9221120237041090561), 0.), [x]) FROM t_doc_constants; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the constants of an `IN`';
SELECT count() FROM t_doc_constants WHERE if(x = 1, nan, 1.) IN (reinterpretAsFloat64(18444492273895866368), 5.);
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_constants WHERE if(x = 1, nan, 1.) IN (reinterpretAsFloat64(18444492273895866368), 5.); -- { serverError NOT_IMPLEMENTED }

SELECT '-- a parameter of an aggregate function';
EXPLAIN plan_document = 1
SELECT groupArrayInsertAt(reinterpretAsFloat64(18444492273895866368), 3)(toFloat64(x), x) FROM t_doc_constants; -- { serverError NOT_IMPLEMENTED }

SELECT '-- constants with an exact text';
EXPLAIN plan_document = 1
SELECT
    if(x = 0, nan, -0.) AS a,
    if(x = 0, -inf, reinterpretAsFloat64(1::UInt64)) AS b,
    if(x = 0, 0.1::Float32, nan::Float32) AS c,
    if(x = 0, 1.10::Decimal(9, 2), 2::Decimal(9, 2)) AS d,
    if(x = 0, [1, NULL], []) AS e,
    if(x = 0, 'a\'b\n', toLowCardinality('c')) AS f,
    x IN (nan, 1.) AS g
FROM t_doc_constants;

SELECT '-- constants whose text needs a cast to keep the type';
SELECT toTypeName(if(x = 0, toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00000000-0000-0000-0000-000000000001'))),
    toTypeName(if(x = 0, toInt128(-7), toInt128(7))), toTypeName(if(x = 0, map('a', 1), map('b', 2)))
FROM t_doc_constants WHERE x = 1;
EXPLAIN plan_document = 1
SELECT
    if(x = 0, toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00000000-0000-0000-0000-000000000001')) AS a,
    if(x = 0, toInt128(-7), toInt128(7)) AS b,
    if(x = 0, map('a', 1), map('b', 2)) AS c,
    a IN (toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00000000-0000-0000-0000-000000000002')) AS d
FROM t_doc_constants;

DROP TABLE t_doc_constants;
