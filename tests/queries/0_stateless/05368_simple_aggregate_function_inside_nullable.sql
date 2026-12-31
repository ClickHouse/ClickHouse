-- Tags: no-fasttest
-- SimpleAggregateFunction cannot be inside Nullable or LowCardinality, like AggregateFunction:
-- merges apply the function only to a column whose outermost type is SimpleAggregateFunction.

CREATE TABLE t_n (k UInt32, m Nullable(SimpleAggregateFunction(sum, UInt64))) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m SimpleAggregateFunction(sum, UInt64) NULL) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m SimpleAggregateFunction(sum, UInt64) DEFAULT NULL) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m SimpleAggregateFunction(max, LowCardinality(String)) DEFAULT NULL) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m LowCardinality(SimpleAggregateFunction(max, String))) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m LowCardinality(SimpleAggregateFunction(max, Nullable(String)))) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST(1, 'Nullable(SimpleAggregateFunction(sum, UInt64))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE DICTIONARY d_n (id UInt64, v Nullable(SimpleAggregateFunction(sum, UInt64))) PRIMARY KEY id SOURCE(NULL()) LIFETIME(0) LAYOUT(HASHED()); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_n (k UInt32, m SimpleAggregateFunction(sum, UInt64), x NULL DEFAULT m) ENGINE = MergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

CREATE TABLE t (k UInt32, m SimpleAggregateFunction(sum, UInt64), n SimpleAggregateFunction(sum, Nullable(UInt64)), s SimpleAggregateFunction(max, LowCardinality(String))) ENGINE = AggregatingMergeTree ORDER BY k;
ALTER TABLE t ADD COLUMN a SimpleAggregateFunction(sum, UInt64) NULL; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SET data_type_default_nullable = 1;
CREATE TABLE t_n (k UInt32 NOT NULL, m SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t ADD COLUMN a SimpleAggregateFunction(sum, UInt64); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t MODIFY COLUMN m SimpleAggregateFunction(sum, UInt64) COMMENT 'm'; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SET data_type_default_nullable = 0;

CREATE TABLE src (k UInt32, v Nullable(UInt64), s String) ENGINE = Memory;
INSERT INTO src VALUES (1, 10, 'b'), (1, NULL, 'a'), (1, 20, 'c');
INSERT INTO t SELECT k, v, v, s FROM src SETTINGS insert_null_as_default = 1;
INSERT INTO t SELECT k, v, v, s FROM src WHERE v = 10 SETTINGS insert_null_as_default = 1;
OPTIMIZE TABLE t FINAL;
SELECT k, m, n, s, toTypeName(m) FROM t;
SELECT count() FROM t WHERE m IN (40, 50);
SELECT -1 IN (SELECT m FROM t), 40 IN (SELECT m FROM t);
SELECT toInt64(40) IN (SELECT m FROM t) SETTINGS transform_null_in = 1;
SELECT m IN (toUInt64(k), m), m NOT IN (toUInt64(k), m + 1), m IN toString(m) FROM t;
WITH CAST(toUInt8(number), 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS v SELECT v IN ('true', toString(v)), v IN (toString(v), toUInt8(number)) FROM numbers(3);
CREATE TABLE t_ttl (k UInt64, m SimpleAggregateFunction(sum, UInt64), d DateTime) ENGINE = MergeTree ORDER BY k TTL d DELETE WHERE m IN toString(k) OR m IN (k + 1, toString(k + 2));
INSERT INTO t_ttl VALUES (1, 1, '2000-01-01') (2, 3, '2000-01-01') (3, 5, '2000-01-01') (4, 4, '2100-01-01') (5, 9, '2000-01-01');
OPTIMIZE TABLE t_ttl FINAL;
SELECT k, m FROM t_ttl ORDER BY k;
SELECT (SELECT max(m) FROM t) AS x, toTypeName(x);
SELECT (SELECT m FROM t WHERE 0) AS x, toTypeName(x);
SELECT (SELECT max(i.m) FROM t AS i WHERE i.k = o.k) AS x, toTypeName(x) FROM t AS o;
SELECT (SELECT n FROM t) AS x, toTypeName(x), (SELECT i.n FROM t AS i WHERE i.k = o.k) AS y, toTypeName(y) FROM t AS o;
SELECT sumSimpleStateIf(toNullable(number), number > 0) AS x, toTypeName(x), hex(sumSimpleStateIfState(toNullable(number), number > 0)) FROM numbers(3);
SELECT sumSimpleStateIf(if(number < 5, NULL, toNullable(number)), number > 0) AS x, toTypeName(x), hex(sumSimpleStateIfState(if(number < 5, NULL, toNullable(number)), number > 0)) FROM numbers(3);
SELECT argMax(m, toNullable(k)) AS x, toTypeName(x), argMax(m, if(k > 5, toNullable(k), NULL)) AS y, toTypeName(y) FROM t;
SELECT (SELECT CAST(1, 'SimpleAggregateFunction(max, SimpleAggregateFunction(sum, UInt64))')) AS x, toTypeName(x);
CREATE TABLE mut (k UInt32, x Nullable(UInt64), y Nullable(UInt64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO mut VALUES (1, 0, 0);
ALTER TABLE mut UPDATE x = (SELECT m FROM t), y = (SELECT m FROM t WHERE 0) WHERE 1 SETTINGS mutations_sync = 2, mutations_execute_subqueries_on_initiator = 1;
SELECT x, y FROM mut;
CREATE TABLE d AS t ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t, m);
SELECT count() FROM d WHERE m = 40 SETTINGS optimize_skip_unused_shards = 1;
SELECT nullIf(m, 0) AS x, toTypeName(x), nullIf(m, 40) AS y, toTypeName(y) FROM t;
SELECT r.m AS x, toTypeName(x) FROM (SELECT arrayJoin([1, 2]) AS k) AS l LEFT JOIN t AS r ON l.k = r.k ORDER BY l.k SETTINGS join_use_nulls = 1;
SELECT toNullable(m) AS x, toTypeName(x), arrayElementOrNull([m], 2) AS y, toTypeName(y) FROM t;
SELECT m, toTypeName(m) FROM t GROUP BY ROLLUP(m) ORDER BY m SETTINGS group_by_use_nulls = 1;
SELECT maxOrNull(m) AS x, toTypeName(x), any(m) AS y, toTypeName(y) FROM t WHERE k > 5 SETTINGS aggregate_functions_null_for_empty = 1;
SELECT accurateCastOrNull('true', 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS x, toTypeName(x), CAST(toNullable('true'), 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS y, toTypeName(y) SETTINGS cast_keep_nullable = 1;
-- Text inside Dynamic or Variant is parsed as Bool, numbers are kept as UInt8.
WITH arrayJoin([CAST('true', 'Dynamic'), CAST(2, 'Dynamic'), CAST('2', 'Dynamic'), NULL]) AS d SELECT accurateCastOrNull(d, 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS x, toTypeName(x), accurateCastOrNull(CAST(d, 'Dynamic(max_types=0)'), 'SimpleAggregateFunction(sumWithOverflow, Bool)'), accurateCastOrDefault(d, 'SimpleAggregateFunction(sumWithOverflow, Bool)');
WITH arrayJoin([CAST('true', 'Variant(String, UInt64)'), CAST(toUInt64(2), 'Variant(String, UInt64)'), NULL]) AS v SELECT accurateCastOrNull(v, 'SimpleAggregateFunction(sumWithOverflow, Bool)'), accurateCastOrDefault(v, 'SimpleAggregateFunction(sumWithOverflow, Bool)'), CAST(v, 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS x, toTypeName(x), accurateCast(v, 'SimpleAggregateFunction(sumWithOverflow, Bool)'), CAST(CAST(v, 'Dynamic'), 'SimpleAggregateFunction(sumWithOverflow, Bool)') SETTINGS cast_keep_nullable = 1;
SELECT toLowCardinality(CAST(s, 'SimpleAggregateFunction(max, String)')) AS x, toTypeName(x) FROM t;
SELECT materialize(toUInt8(2)) IN (SELECT anySimpleState(toUInt8(1))) SETTINGS rewrite_in_to_join = 1;
SELECT materialize(toUInt8(1)) IN (SELECT anySimpleState(true)) SETTINGS rewrite_in_to_join = 1;
SELECT materialize('true') IN (SELECT CAST(1, 'SimpleAggregateFunction(sumWithOverflow, Bool)')) SETTINGS rewrite_in_to_join = 1;
-- A result of -SimpleState stays a SimpleAggregateFunction, over a Nullable type.
SELECT number % 2 AS g, minSimpleStateIf(toNullable(number), number > 2) AS x, toTypeName(x) FROM numbers(4) GROUP BY g ORDER BY g;
SELECT minSimpleState(toNullable(number)) FILTER (WHERE number > 5) AS x, toTypeName(x) FROM numbers(3);
SELECT minSimpleStateArgMax(number, if(number > 5, number, NULL)) AS x, toTypeName(x) FROM numbers(3);
SELECT minSimpleStateIfOrNull(number, number > 5) AS x, toTypeName(x) FROM numbers(3);
SELECT minSimpleStateIfMerge(s) AS x, toTypeName(x) FROM (SELECT minSimpleStateIfState(toNullable(number), number > 5) AS s FROM numbers(3));
CREATE TABLE je (k UInt32, m SimpleAggregateFunction(sum, UInt64)) ENGINE = Join(ANY, LEFT, k) SETTINGS join_use_nulls = 1;
INSERT INTO je VALUES (1, 5);
SELECT joinGet(je, 'm', toUInt32(1)), joinGet(je, 'm', toUInt32(2)) AS x, toTypeName(x);
CREATE TABLE nx (k UInt32, m SimpleAggregateFunction(sum, UInt64), x Nullable(UInt64) MATERIALIZED nullIf(m, 0), INDEX i nullIf(m, 0) TYPE minmax) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO nx VALUES (1, 0), (2, 5);
SELECT k, x FROM nx ORDER BY k;
SELECT k FROM nx WHERE nullIf(m, 0) = 5;
INSERT INTO FUNCTION file(currentDatabase() || '_05368.orc', 'ORC', 'a Nullable(Int128)') SELECT toInt128(number) FROM numbers(2) UNION ALL SELECT NULL SETTINGS engine_file_truncate_on_insert = 1;
SELECT arraySort(groupArray(a)), toTypeName(any(a)) FROM file(currentDatabase() || '_05368.orc', 'ORC', 'a SimpleAggregateFunction(max, Int128)') SETTINGS input_format_null_as_default = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05368.arrow', 'Arrow', 'a Nullable(Int128)') SELECT toInt128(number) FROM numbers(2) UNION ALL SELECT NULL SETTINGS engine_file_truncate_on_insert = 1;
SELECT arraySort(groupArray(a)), toTypeName(any(a)) FROM file(currentDatabase() || '_05368.arrow', 'Arrow', 'a SimpleAggregateFunction(max, Int128)') SETTINGS input_format_null_as_default = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_05368_composite.arrow', 'Arrow', 'l Array(UInt64), t Tuple(a UInt64, b String), m Map(String, UInt64), u Tuple(a Int128, b String)') SELECT [1, 2], (1, 'a'), map('a', 1), (toInt128(2), 'b') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_05368_composite.arrow', 'Arrow', 'l SimpleAggregateFunction(groupArrayArray, Array(UInt64)), t SimpleAggregateFunction(anyLast, Tuple(a UInt64, b String)), m SimpleAggregateFunction(sumMap, Map(String, UInt64)), u SimpleAggregateFunction(anyLast, Tuple(Int128, String))');
INSERT INTO FUNCTION file(currentDatabase() || '_05368_opaque.arrow', 'Arrow') SELECT CAST(42::Dynamic, 'SimpleAggregateFunction(any, Dynamic)') AS d SETTINGS output_format_arrow_unsupported_types = 'binary', engine_file_truncate_on_insert = 1;
SELECT hex(CAST(d AS String)), toTypeName(d) FROM file(currentDatabase() || '_05368_opaque.arrow', 'Arrow', 'd SimpleAggregateFunction(any, Dynamic)');
CREATE TABLE v (k UInt32, m SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO v VALUES (1, 1 + 1);
SELECT m, if(k > 0, m, m), CASE WHEN k > 0 THEN m ELSE m END, toTypeName(if(k > 0, m, m)) FROM v;
CREATE TABLE b (k UInt32, v SimpleAggregateFunction(sumWithOverflow, Bool), a SimpleAggregateFunction(any, Bool), s SimpleAggregateFunction(sumWithOverflow, SimpleAggregateFunction(any, Bool))) ENGINE = Memory;
INSERT INTO b SELECT 1, toUInt16(2), toUInt16(2), toUInt16(2);
INSERT INTO b SELECT 2, toNullable(toUInt16(2)), toNullable(toUInt16(2)), toNullable(toUInt16(2)) SETTINGS insert_null_as_default = 1;
INSERT INTO b SELECT 3, toNullable('true'), toNullable('true'), toNullable('true') SETTINGS insert_null_as_default = 1;
SELECT k, toUInt8(v), toUInt8(a), toUInt8(s), toUInt16(2) IN (SELECT v FROM b WHERE k = 1), toUInt16(2) IN (SELECT a FROM b WHERE k = 1), toUInt16(2) IN (SELECT s FROM b WHERE k = 1) FROM b ORDER BY k;
SELECT 'true' IN (SELECT CAST(1, 'SimpleAggregateFunction(sumWithOverflow, Bool)')), toFixedString('true', 4) IN (SELECT CAST(1, 'SimpleAggregateFunction(groupBitOr, Bool)')), 'true' IN (SELECT s FROM b WHERE k = 3);
SELECT tuple('true') IN (SELECT tuple(a) FROM b), tuple('true') IN (SELECT tuple(CAST(true, 'SimpleAggregateFunction(sumWithOverflow, Bool)'))), tuple('(2)') IN (SELECT tuple(CAST(tuple(2), 'SimpleAggregateFunction(any, Tuple(UInt64))'))), tuple('{"a":1}') IN (SELECT tuple(CAST('{"a":1}', 'SimpleAggregateFunction(any, JSON)'))), tuple(CAST('true' AS Variant(String, UInt64))) IN (SELECT tuple(a) FROM b);
SELECT accurateCastOrNull(tuple('true'), 'Tuple(SimpleAggregateFunction(sumWithOverflow, Bool))'), accurateCastOrNull(tuple('x'), 'Tuple(SimpleAggregateFunction(any, Bool))'), accurateCastOrNull(tuple(map('a', 1)), 'Tuple(SimpleAggregateFunction(any, JSON))'), accurateCastOrNull(tuple('x'), 'Tuple(SimpleAggregateFunction(any, JSON))');
SELECT k, (SELECT count() FROM numbers(5) WHERE number = b.v) FROM b ORDER BY k;
SELECT accurateCastOrNull(CAST([1., 2.], 'Array(Dynamic)'), 'QBit(SimpleAggregateFunction(max, Float32), 2)'), accurateCastOrNull(CAST([1., 'a'], 'Array(Variant(Float64, String))'), 'QBit(SimpleAggregateFunction(max, Float32), 2)');
SELECT CAST('{"a":"2020-01-01 00:00:00.123"}'::JSON(a DateTime64(3)) AS JSON(a SimpleAggregateFunction(any, DateTime))) SETTINGS json_use_optimized_type_conversion = 1;
SELECT arrayIntersect(a, a), arrayUnion(a, a), arraySymmetricDifference(a, a), arrayIntersect(a, [toNullable(toUInt64(1)), NULL]), arrayJaccardIndex(a, [toNullable(toUInt64(1))]) FROM (SELECT [CAST(1, 'SimpleAggregateFunction(sum, UInt64)')] AS a);
SELECT m <=> toNullable(toUInt64(40)), m IS DISTINCT FROM toNullable(toUInt64(40)) FROM t;
CREATE TABLE jn (k UInt32, x Nullable(UInt64)) ENGINE = Memory;
INSERT INTO jn VALUES (1, 40), (1, 30), (1, NULL);
CREATE TABLE ju (u UInt32) ENGINE = MergeTree ORDER BY u;
INSERT INTO ju VALUES (30), (40);
SELECT count() FROM t AS l JOIN jn AS r ON l.m = r.x SETTINGS query_plan_join_swap_table = 'false';
SELECT count() FROM t AS l JOIN jn AS r ON l.m = r.x SETTINGS query_plan_join_swap_table = 'true', enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SELECT count() FROM t AS l JOIN jn AS r ON l.m = r.x JOIN ju ON ju.u = r.x;
SELECT count() FROM t AS l, jn AS r WHERE l.m = r.x;
SELECT count() FROM t AS l JOIN jn AS r ON l.k = r.k WHERE l.m = r.x;
SELECT count() FROM t AS l JOIN jn AS r ON l.k = r.k AND l.m > r.x SETTINGS query_plan_join_swap_table = 'false';
SELECT count() FROM t AS l ASOF JOIN jn AS r ON l.k = r.k AND l.m >= r.x;
SELECT count() FROM t AS l JOIN jn AS r ON l.m <=> r.x;
SELECT arrayIntersect([tuple(m)], [tuple(toNullable(toUInt64(40)))]), tuple(m) <=> tuple(toNullable(toUInt64(40))), [m] = [toNullable(toUInt64(40))], if(k > 0, m, NULL) AS x, toTypeName(x) FROM t;
SELECT sum(if(number > 0, CAST(1, 'SimpleAggregateFunction(sum, UInt64)'), NULL)) AS x, toTypeName(x), min(if(number > 0, CAST(1, 'SimpleAggregateFunction(sumWithOverflow, Bool)'), NULL)) AS y, toTypeName(y) FROM numbers(3);
SELECT x, toTypeName(x) FROM (SELECT m AS x FROM t UNION ALL SELECT NULL) ORDER BY x;
SELECT count(), toTypeName(any(m)) FROM t JOIN (SELECT x AS m FROM jn) AS r USING (m);
CREATE TABLE jd (d Date) ENGINE = Memory;
CREATE TABLE jt (t SimpleAggregateFunction(max, DateTime('UTC'))) ENGINE = Memory;
INSERT INTO jd VALUES ('2024-01-01');
INSERT INTO jt VALUES ('2024-01-01 00:00:00');
SELECT count() FROM jd AS a JOIN jt AS b ON a.d = b.t WHERE a.d IN ('2024-01-01', '2024-01-02');
SELECT count() FROM jd AS a RIGHT JOIN jt AS b ON a.d = b.t WHERE a.d IN ('2024-01-01', '2024-01-02');
SELECT k, toTypeName(k) FROM (SELECT CAST(1, 'SimpleAggregateFunction(max, UInt8)') AS k) AS s1 FULL JOIN (SELECT CAST(2, 'SimpleAggregateFunction(max, UInt8)') AS k) AS s2 USING (k) INNER JOIN (SELECT 2::Nullable(UInt8) AS k) AS s3 USING (k);
SELECT n, lag(x) OVER (ORDER BY n) AS l, toTypeName(l), lead(x) OVER (ORDER BY n) FROM (SELECT number AS n, CAST(number, 'SimpleAggregateFunction(max, UInt64)') AS x FROM numbers(3)) ORDER BY n SETTINGS lag_lead_use_nulls = 1;
SELECT * FROM format(Values, 'a Array(SimpleAggregateFunction(max, UInt64)), m Map(String, SimpleAggregateFunction(max, UInt64)), t Array(Tuple(SimpleAggregateFunction(max, UInt64), UInt8))', '([NULL, toNullable(toUInt64(2))], map(''a'', NULL, ''b'', toNullable(toUInt64(2))), [(NULL, 1), (toNullable(toUInt64(2)), 2)])') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
SELECT b, CAST(c, 'Array(UInt8)') FROM format(Values, 'b Array(SimpleAggregateFunction(sumWithOverflow, Bool)), c Array(SimpleAggregateFunction(sumWithOverflow, Bool))', '([toNullable(''true''), NULL, NULL], [NULL, toNullable(2)])') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
WITH CAST(toDateTime('2024-01-01 00:00:00'), 'SimpleAggregateFunction(max, DateTime)') AS hit, CAST(toDateTime('2024-01-01 00:00:01'), 'SimpleAggregateFunction(max, DateTime)') AS miss, materialize(CAST([toDate('2024-01-01')], 'Array(LowCardinality(Date))')) AS lc, materialize([toDate('2024-01-01')]) AS plain
SELECT has(lc, hit), indexOf(lc, hit), countEqual(lc, hit), has(plain, hit), has(lc, miss), indexOf(lc, miss), countEqual(lc, miss), has(plain, miss) SETTINGS allow_suspicious_low_cardinality_types = 1, session_timezone = 'UTC';
CREATE TABLE kd (d Nullable(Date)) ENGINE = MergeTree ORDER BY d SETTINGS allow_nullable_key = 1;
INSERT INTO kd VALUES ('2024-01-01');
SELECT count() FROM kd WHERE d <= CAST(toDateTime('2024-01-01 00:00:00'), 'SimpleAggregateFunction(max, DateTime)') SETTINGS session_timezone = 'UTC', force_primary_key = 1;
CREATE TABLE c (k UInt32, v Variant(SimpleAggregateFunction(any, UInt64), String), t Nullable(Tuple(x SimpleAggregateFunction(sum, UInt64)))) ENGINE = MergeTree ORDER BY k;
INSERT INTO c SELECT 1, CAST(5, 'SimpleAggregateFunction(any, UInt64)'), tuple(42);
INSERT INTO c VALUES (2, 'x', NULL);
SELECT k, v.`SimpleAggregateFunction(any, UInt64)` AS e, toTypeName(e), t.x AS x, toTypeName(x), variantElement(v, 'SimpleAggregateFunction(any, UInt64)'), tupleElement(t, 'x') FROM c ORDER BY k;
SELECT d.`SimpleAggregateFunction(any, UInt64)` AS x, toTypeName(x), s.`SimpleAggregateFunction(any, UInt64)` FROM (SELECT arrayJoin([CAST(CAST(5, 'SimpleAggregateFunction(any, UInt64)'), 'Dynamic'), 'x'::Dynamic]) AS d, CAST(d, 'Dynamic(max_types=0)') AS s) ORDER BY x;
SELECT sum(v), avg(v), max(v) AS x, toTypeName(x), sumForEach([v]), sumMap(map('a', v)) FROM (SELECT CAST(CAST(number, 'SimpleAggregateFunction(sum, UInt64)'), 'Variant(SimpleAggregateFunction(sum, UInt64))') AS v FROM numbers(3));
CREATE TABLE dr_src (id UInt64, s Date, e Date, v UInt64) ENGINE = Memory;
INSERT INTO dr_src VALUES (1, '2024-01-01', '2024-01-31', 7);
CREATE DICTIONARY dr (id UInt64, s SimpleAggregateFunction(min, Date), e Date, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dr_src' DB currentDatabase())) LIFETIME(0) LAYOUT(RANGE_HASHED()) RANGE(MIN s MAX e);
SELECT dictGet('dr', 'v', toUInt64(1), toDate('2024-01-10')), dictGet('dr', 'v', toUInt64(1), toDate('2024-02-10'));
CREATE TABLE cb (v Variant(SimpleAggregateFunction(sumWithOverflow, Bool), String), d Dynamic, t Nullable(Tuple(x SimpleAggregateFunction(sumWithOverflow, Bool)))) ENGINE = Memory;
INSERT INTO cb SELECT CAST(toUInt8(2), 'SimpleAggregateFunction(sumWithOverflow, Bool)') AS x, CAST(x, 'Dynamic'), tuple(x);
SELECT toUInt16(2) IN (SELECT v.`SimpleAggregateFunction(sumWithOverflow, Bool)` FROM cb), toUInt16(2) IN (SELECT d.`SimpleAggregateFunction(sumWithOverflow, Bool)` FROM cb), toUInt16(2) IN (SELECT t.x FROM cb), toUInt16(2) IN (SELECT variantElement(v, 'SimpleAggregateFunction(sumWithOverflow, Bool)') FROM cb), toUInt16(2) IN (SELECT dynamicElement(d, 'SimpleAggregateFunction(sumWithOverflow, Bool)') FROM cb), toUInt16(2) IN (SELECT tupleElement(t, 'x') FROM cb);
SELECT v, toTypeName(v) FROM format(TSVWithNamesAndTypes, 'v\nNullable(SimpleAggregateFunction(sum, UInt64))\n42\n');
SELECT * FROM format(TSVWithNamesAndTypes, concat('v\n', repeat('Array(', 200), 'SimpleAggregateFunction(any, UInt8)', repeat(')', 200), '\n[]\n')); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
SELECT * FROM format(CSVWithNamesAndTypes, 'v SimpleAggregateFunction(sum, Nullable(UInt64))', '"v"\n"Nullable(SimpleAggregateFunction(sum, UInt64))"\n42\n');
SELECT * FROM format(TSV, 'v\nNullable(SimpleAggregateFunction(sum, UInt64))\n42\n');
SELECT * FROM format(RowBinaryWithNamesAndTypes, unhex('0101762e4e756c6c61626c652853696d706c6541676772656761746546756e6374696f6e2873756d2c2055496e7436342929002a00000000000000'));
SELECT * FROM format(RowBinaryWithNamesAndTypes, unhex('02016b017603232e0373756d00010401000000002a00000000000000')) SETTINGS input_format_binary_decode_types_in_binary_format = 1;
SELECT * FROM format(JSON, 'v SimpleAggregateFunction(sum, Nullable(UInt64))', '{"meta": [{"name": "v", "type": "Nullable(SimpleAggregateFunction(sum, UInt64))"}], "data": [{"v": 42}]}');
SELECT * FROM format(JSONColumnsWithMetadata, 'v SimpleAggregateFunction(sum, Nullable(UInt64))', '{"meta": [{"name": "v", "type": "Nullable(SimpleAggregateFunction(sum, UInt64))"}], "data": {"v": [42]}}');
-- ArrowStream written by an older version: q Nullable(SimpleAggregateFunction(any, QBit(Float32, 2))), j JSON(a Nullable(SimpleAggregateFunction(any, UInt64))).
SELECT q, j FROM format(ArrowStream, 'q SimpleAggregateFunction(any, Nullable(QBit(Float32, 2))), j JSON(a SimpleAggregateFunction(any, Nullable(UInt64)))', unhex('ffffffff280200001000000000000a000c000600050008000a00000000010400100000000c000c0000000400000008000c0000001800000004000000010000000200000000000000000000000200000008010000180000000000120014000800000007000c0000000000100012000000000000040c000000c80000000c000000010000006a000000020000007000000004000000b4feffff4400000004000000360000004a534f4e2861204e756c6c61626c652853696d706c6541676772656761746546756e6374696f6e28616e792c2055496e7436342929290000180000004152524f573a657874656e73696f6e3a6d65746164617461000000001cffffff200000000400000011000000636c69636b686f7573652e6f7061717565000000140000004152524f573a657874656e73696f6e3a6e616d650000000004000600040000000000120014000800060007000c0000000000100012000000000001040c000000c80000000c0000000100000071000000020000007000000004000000a0ffffff3c000000040000002e00000053696d706c6541676772656761746546756e6374696f6e28616e792c205142697428466c6f617433322c203229290000180000004152524f573a657874656e73696f6e3a6d657461646174610000000008000c000400080008000000200000000400000011000000636c69636b686f7573652e6f7061717565000000140000004152524f573a657874656e73696f6e3a6e616d65000000000400040004000000ffffffffe800000014000000000000000c0018000600050008000c000c000000000304001c0000006000000000000000000000000c001c001000040008000c000c0000008000000014000000a000000001000000000000000000000006000000000000000000000009000000000000001000000000000000100000000000000020000000000000001100000000000000380000000000000000000000000000003800000000000000100000000000000048000000000000001400000000000000000000000200000001000000000000000000000000000000010000000000000000000000000000000400040004000000ffffffffffffffff0100000000000000ffffffffffffffff0000000009000000ffffffffffffffff020000803f0000004000000000000000ffffffffffffffff000000000c000000ffffffffffffffff01016100050000000000000000000000ffffffff00000000'));
-- ArrowStream written by 26.10: s SimpleAggregateFunction(any, JSON(a Nullable(SimpleAggregateFunction(any, UInt64)))).
SELECT s FROM format(ArrowStream, 's SimpleAggregateFunction(any, JSON(a SimpleAggregateFunction(any, Nullable(UInt64))))', unhex('ffffffff600100001000000000000a000c000600050008000a00000000010400100000000c000c0000000400000008000c00000018000000040000000100000002000000000000000000000001000000180000000000120014000800000007000c0000000000100012000000000000040c000000f00000000c000000010000007300000002000000980000000400000078ffffff64000000040000005400000053696d706c6541676772656761746546756e6374696f6e28616e792c204a534f4e2861204e756c6c61626c652853696d706c6541676772656761746546756e6374696f6e28616e792c2055496e7436342929292900000000180000004152524f573a657874656e73696f6e3a6d657461646174610000000008000c000400080008000000200000000400000011000000636c69636b686f7573652e6f7061717565000000140000004152524f573a657874656e73696f6e3a6e616d65000000000400040004000000ffffffffa800000014000000000000000c0018000600050008000c000c000000000304001c0000002800000000000000000000000c001c001000040008000c000c000000500000001400000060000000010000000000000000000000030000000000000000000000000000000000000000000000000000001000000000000000100000000000000014000000000000000000000001000000010000000000000000000000000000000400040004000000ffffffffffffffff000000000c000000ffffffffffffffff01016100050000000000000000000000ffffffff00000000'));
SELECT number, number = ALL (SELECT CAST(number, 'SimpleAggregateFunction(sum, UInt64)') FROM numbers(1)), number != ANY (SELECT CAST(number, 'SimpleAggregateFunction(sum, UInt64)') FROM numbers(1)) FROM numbers(3) ORDER BY number;
SELECT toUInt8(2) = ALL (SELECT CAST(toUInt8(2), 'SimpleAggregateFunction(sumWithOverflow, Bool)')), singleValueOrNull(x) AS s, toTypeName(s) FROM (SELECT CAST(7, 'SimpleAggregateFunction(sum, UInt64)') AS x);
SELECT transform(number, [0], [CAST('a', 'SimpleAggregateFunction(any, String)')], CAST('b', 'SimpleAggregateFunction(any, String)')) AS r, toTypeName(r), arrayElement([CAST('a', 'SimpleAggregateFunction(any, String)')], toLowCardinality(number + 1)) AS e, toTypeName(e) FROM numbers(2) SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;

DROP DICTIONARY dr;
DROP TABLE d;
DROP TABLE b, c, cb, dr_src, jd, je, jn, jt, ju, kd, mut, nx, src, t, t_ttl, v;
