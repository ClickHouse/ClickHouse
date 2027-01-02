-- A stateful function, such as `rowNumberInBlock`, must see only the rows that passed the filters below it. The document of
-- such a query has a `filter` node of its own: with one condition for both filters it would return other rows.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET max_threads = 1, max_block_size = 65505;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_filter_push_down = 1, query_plan_merge_filters = 1;

-- The rows that the filters return depend on the order of the rows in the table.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_doc_stateful;
CREATE TABLE t_doc_stateful (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_stateful SELECT number, number FROM numbers(1, 6);

SELECT '-- the second filter is stateful';
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE y > 1) WHERE rowNumberInBlock() % 2 = 0 ORDER BY x
SETTINGS optimize_move_to_prewhere = 0;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE y > 1) WHERE rowNumberInBlock() % 2 = 0 ORDER BY x
SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- the first filter is stateful';
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE rowNumberInAllBlocks() % 2 = 0) WHERE rowNumberInAllBlocks() % 2 = 0 ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_stateful WHERE rowNumberInAllBlocks() % 2 = 0) WHERE rowNumberInAllBlocks() % 2 = 0 ORDER BY x;

SELECT '-- `PREWHERE` and a stateful `WHERE`';
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE rowNumberInBlock() % 2 = 0 ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE rowNumberInBlock() % 2 = 0 ORDER BY x;

SELECT '-- a document with the two filters';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_stateful", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "rowNumberInBlock() % 2 = 0"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$;
EXPLAIN plan_document = 1
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_stateful", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "rowNumberInBlock() % 2 = 0"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$;

SELECT '-- filters without a stateful function are one condition';
EXPLAIN plan_document = 1
SELECT x FROM t_doc_stateful PREWHERE y > 1 WHERE x < 5 ORDER BY x;

DROP TABLE t_doc_stateful;

-- ------------------------------------------------------------

-- The text of every NaN is `nan`, but NaN values with other bits are different for `GROUP BY`, `IN` and functions of the bits.
-- A plan document with the text would return other rows than the query, so such a constant has no form in a document.

SET max_threads = DEFAULT, max_block_size = DEFAULT;

SET optimize_aggregation_in_order = 0;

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

-- ------------------------------------------------------------

-- The server computes equal texts in one node of a document one time, so two calls of `rand` with different values must
-- not get the same text.

SET make_distributed_plan = 0;

DROP TABLE IF EXISTS some_rows;
CREATE TABLE some_rows (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO some_rows SELECT number FROM numbers(10);

SELECT countIf(a = generateUUIDv4()) FROM (SELECT generateUUIDv4() AS a FROM some_rows);
EXPLAIN plan_document = 1 SELECT countIf(a = generateUUIDv4()) FROM (SELECT generateUUIDv4() AS a FROM some_rows); -- { serverError NOT_IMPLEMENTED }

SELECT 'one call with two uses, and calls with different arguments';
EXPLAIN plan_document = 1 SELECT a, a AS b, rand(1) = rand(2) AS c FROM (SELECT rand() AS a FROM some_rows);

DROP TABLE some_rows;

-- ------------------------------------------------------------

-- A filter of a plan can compute a value, test it and return it. The document gives the value a name in the condition,
-- so it is computed one time: the returned value is the one that the filter tested.

SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

DROP TABLE IF EXISTS filter_rows;
CREATE TABLE filter_rows (x UInt64, v UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 100;
INSERT INTO filter_rows SELECT number, number % 7 FROM numbers(1000);

SELECT '-- a random value and a hash in the filter of a read';
EXPLAIN plan_document = 1 SELECT x, r FROM (SELECT x, rand() AS r FROM filter_rows) WHERE r % 2 = 0 AND x < 100;
EXPLAIN plan_document = 1 SELECT x, h FROM (SELECT x, sipHash64(v) AS h FROM filter_rows) WHERE h % 2 = 0;
SELECT '-- two values, in the order of the condition';
EXPLAIN plan_document = 1 SELECT x, s, h FROM (SELECT x, sipHash64(v) AS h, x + v AS s FROM filter_rows) WHERE h % 2 = 0 AND s % 3 = 0;
SELECT '-- the whole condition is returned';
EXPLAIN plan_document = 1 SELECT x, c FROM (SELECT x, x % 2 = 1 AS c FROM filter_rows) WHERE c;
SELECT '-- a filter above an aggregation, with a value of `grouping`';
EXPLAIN plan_document = 1
SELECT k, g, d FROM (SELECT v AS k, grouping(k) AS g, sum(x) + rand() AS d FROM filter_rows GROUP BY ROLLUP(k)) WHERE d % 2 = 0 AND g = 0;

SELECT '-- the returned values pass the condition, and the read uses the primary key: rows with a wrong value, rows with a wrong key';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "filter_rows", "columns": ["x", "r"], "filter": "(rand() AS r) % 2 = 0 AND x < 100"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["countIf(r % 2 = 1) AS wrong_values", "countIf(x >= 100) AS wrong_keys"]}]}$plan$
SETTINGS force_primary_key = 1;
SELECT '-- the same in a filter node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "filter_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "(rand() AS r) % 2 = 0", "columns": ["x", "r"]},
  {"id": "a", "op": "aggregate", "input": "f", "aggregates": ["countIf(r % 2 = 1) AS wrong_values"]}]}$plan$;

DROP TABLE filter_rows;
