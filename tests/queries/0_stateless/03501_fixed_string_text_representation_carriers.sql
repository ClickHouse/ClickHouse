-- Tags: no-fasttest
-- no-fasttest: uses base64Encode, which is not built in the fast test.
-- FixedString(N, 'representation'): values are stored as N raw bytes and converted from/to Hex, Base64, Base64URL or Base58 text.

SELECT '-- A partition value held by a Dynamic or a Variant is not parsed again';
DROP TABLE IF EXISTS t_fs_partition_carrier;
CREATE TABLE t_fs_partition_carrier (id FixedString(2, 'Base58'), label String) ENGINE = MergeTree ORDER BY id PARTITION BY id;
INSERT INTO t_fs_partition_carrier VALUES ('AKb', 'target'), ('zz', 'other');
ALTER TABLE t_fs_partition_carrier DROP PARTITION CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic);
SELECT toString(id), label FROM t_fs_partition_carrier;
INSERT INTO t_fs_partition_carrier VALUES ('AKb', 'target');
ALTER TABLE t_fs_partition_carrier DROP PARTITION CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Variant(FixedString(2, 'Base58'), UInt64));
SELECT toString(id), label FROM t_fs_partition_carrier;
DROP TABLE t_fs_partition_carrier;

SELECT '-- A represented value in an Array of Dynamic held by a Dynamic or in a Map held by a Variant keeps its text';
SELECT groupArrayInsertAt(CAST([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)] AS Dynamic), 2)([CAST('zz' AS FixedString(2, 'Base58'))], 1);
SELECT groupArrayInsertAt(CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Dynamic), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Variant(Map(String, FixedString(2, 'Base58')), UInt64)), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);

SELECT '-- sumMapFiltered reads the keys of a raw FixedString and of a represented one by their bytes';
SELECT sumMapFiltered([toFixedString('zz', 2)])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([toFixedString('ab', 2)], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([toFixedString('cd', 2)], [toUInt64(1)]);
SELECT sumMapFiltered([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)])([CAST('6162' AS FixedString(2, 'Hex'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([CAST('8Qq' AS FixedString(2, 'Base58'))], [toUInt64(1)]);

SELECT '-- A represented value in an Array or a Tuple that a Dynamic holds in a partition value is not parsed again';
DROP TABLE IF EXISTS t_fs_partition_array;
CREATE TABLE t_fs_partition_array (id Array(FixedString(2, 'Base58')), label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY id;
INSERT INTO t_fs_partition_array VALUES (['AKb'], 'target'), (['zz'], 'other');
ALTER TABLE t_fs_partition_array DROP PARTITION tuple([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)]);
SELECT arrayMap(x -> toString(x), id), label FROM t_fs_partition_array;
DROP TABLE t_fs_partition_array;
DROP TABLE IF EXISTS t_fs_partition_tuple;
CREATE TABLE t_fs_partition_tuple (id Tuple(FixedString(2, 'Base58'), UInt8), label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY id;
INSERT INTO t_fs_partition_tuple VALUES (('AKb', 1), 'target'), (('zz', 1), 'other');
ALTER TABLE t_fs_partition_tuple DROP PARTITION tuple(CAST(tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 1) AS Dynamic));
SELECT toString(id.1), label FROM t_fs_partition_tuple;
DROP TABLE t_fs_partition_tuple;

SELECT '-- A Map in a Dynamic in an Array keeps its type in the parameter of an aggregate function';
SELECT arrayMap(xs -> arrayMap(x -> dynamicType(x), xs), groupArrayInsertAt([CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Dynamic)], 2)([CAST(map('k', CAST('zz' AS FixedString(2, 'Base58'))) AS Dynamic)], 1));
SELECT arrayMap(xs -> arrayMap(x -> dynamicType(x), xs), groupArrayInsertAt([CAST(map('k', toFixedString('AKb', 3)) AS Dynamic)], 2)([CAST(map('k', toFixedString('zz', 3)) AS Dynamic)], 1));

SELECT '-- A represented value in an Array of Dynamic that a Dynamic holds is converted by its type';
SELECT * FROM values('v Array(String)', CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Dynamic));
SELECT CAST(CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Dynamic) AS Array(String));

SELECT '-- The combinator State reads the parameter in the same way';
SELECT finalizeAggregation(sumMapFilteredState([toFixedString('zz', 2)])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]));
SELECT finalizeAggregation(groupArrayInsertAtState(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1));
SELECT groupArrayInsertAt(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1);

SELECT '-- A represented identifier compared after ARRAY JOIN does not parse a row that produced no output';
SELECT CAST('6162' AS FixedString(2, 'Hex')) = s FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT CAST('6162' AS FixedString(2, 'Hex')) = s FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 0;
SELECT map('6162', 1)[CAST('6162' AS FixedString(2, 'Hex'))] FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(toString(least(CAST('6162' AS FixedString(2, 'Hex')), s))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(toString(greatest(CAST('6162' AS FixedString(2, 'Hex')), s))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(array(CAST('6162' AS FixedString(2, 'Hex')), s)) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT nullIf(CAST('6162' AS FixedString(2, 'Hex')), s) IS NULL FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;

SELECT '-- An outer Dynamic that holds a Tuple with a Dynamic does not make a partition value parsed again for a multi-column key';
DROP TABLE IF EXISTS t_fs_partition_multi;
CREATE TABLE t_fs_partition_multi (id FixedString(2, 'Base58'), k UInt8, label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY (id, k);
INSERT INTO t_fs_partition_multi VALUES ('AKb', 1, 'target'), ('zz', 1, 'other');
ALTER TABLE t_fs_partition_multi DROP PARTITION CAST(tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 1) AS Dynamic);
SELECT toString(id), k, label FROM t_fs_partition_multi;
DROP TABLE t_fs_partition_multi;

SELECT '-- A represented FixedString that a Variant carries is matched by its bytes in a subquery and is not looked up in a Set of Strings';
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT x = 'ABCD', x IN ('ABCD'), x IN (SELECT 'ABCD');
WITH CAST('ab' AS Variant(FixedString(2), UInt64)) AS x SELECT x IN ('ab'), x IN (SELECT 'ab');
DROP TABLE IF EXISTS t_fs_set_string;
CREATE TABLE t_fs_set_string (s String) ENGINE = Set;
INSERT INTO t_fs_set_string VALUES ('ABCD');
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT x IN t_fs_set_string; -- { serverError UNSUPPORTED_METHOD }
DROP TABLE t_fs_set_string;

SELECT '-- A nullable branch of if does not parse the rows that the condition does not select';
SELECT if(i = 0, CAST('6162' AS FixedString(2, 'Hex')), s) FROM values('i UInt8, s Nullable(String)', (0, 'zz'), (1, '6364')) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT if(i = 0, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM values('i UInt8, s Nullable(String)', (1, 'zz'), (0, '6364')) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT if(i = 0, CAST('6162' AS FixedString(2, 'Hex')), s) FROM values('i UInt8, s Nullable(String)', (0, 'zz'), (1, NULL), (1, '6364')) SETTINGS short_circuit_function_evaluation = 'disable';

SELECT '-- The combinators Array and ForEach read the parameter in the same way as the plain function';
SELECT sumMapFilteredArray([toFixedString('zz', 2)])([[CAST('AKb' AS FixedString(2, 'Base58'))]], [[toUInt64(1)]]);
SELECT groupArrayInsertAtArray(toFixedString('zz', 2), 2)([CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT groupArrayInsertAtForEach(toFixedString('zz', 2), 2)([CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);

SELECT '-- A chain of comparisons through a raw FixedString does not compare two representations';
SELECT a, b FROM (SELECT CAST(arrayJoin(['7a7a', '6162']) AS FixedString(2, 'Hex')) AS a) x CROSS JOIN (SELECT toFixedString(arrayJoin(['zz', 'ab']), 2) AS b) y WHERE a = b AND b = CAST('AKb' AS FixedString(2, 'Base58')) ORDER BY a, b;

SELECT '-- A String partition key takes the text of a represented FixedString value, held by a Dynamic or not';
DROP TABLE IF EXISTS t_fs_partition_string;
CREATE TABLE t_fs_partition_string (p String, label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY p;
INSERT INTO t_fs_partition_string VALUES ('AKb', 'target'), ('zz', 'other');
ALTER TABLE t_fs_partition_string DROP PARTITION CAST('AKb' AS FixedString(2, 'Base58'));
SELECT p, label FROM t_fs_partition_string;
INSERT INTO t_fs_partition_string VALUES ('AKb', 'target');
ALTER TABLE t_fs_partition_string DROP PARTITION CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic);
SELECT p, label FROM t_fs_partition_string;
DROP TABLE t_fs_partition_string;
DROP TABLE IF EXISTS t_fs_partition_string_array;
CREATE TABLE t_fs_partition_string_array (p Array(String), label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY p;
INSERT INTO t_fs_partition_string_array VALUES (['AKb'], 'target'), (['zz'], 'other');
ALTER TABLE t_fs_partition_string_array DROP PARTITION tuple([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)]);
SELECT p, label FROM t_fs_partition_string_array;
DROP TABLE t_fs_partition_string_array;

SELECT '-- A subquery of Strings is parsed as the Variant of a nonconstant probe that can hold a represented FixedString';
SELECT toString(k), k = 'ABCD', k IN (SELECT 'ABCD'), k IN ('ABCD') FROM (SELECT CAST(CAST(arrayJoin(['abcd', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k) ORDER BY 1;
SELECT toString(k), k IN (SELECT 'ab'), k IN ('ab') FROM (SELECT CAST(arrayJoin(['ab', 'cd']) AS Variant(FixedString(2), UInt64)) AS k) ORDER BY 1;

SELECT '-- The combinators ArgMin and ArgMax read the parameter in the same way as the plain function';
SELECT sumMapFilteredArgMin([toFixedString('zz', 2)])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)], 1);
SELECT groupArrayInsertAtArgMax(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1, 1);

SELECT '-- A Nullable tuple partition value is read by its element types';
DROP TABLE IF EXISTS t_fs_partition_nullable_tuple;
CREATE TABLE t_fs_partition_nullable_tuple (k FixedString(2, 'Base58'), id UInt8, label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY (k, id);
INSERT INTO t_fs_partition_nullable_tuple VALUES ('AKb', 1, 'target'), ('4k8', 1, 'other'), ('AKb', 2, 'other');
ALTER TABLE t_fs_partition_nullable_tuple DROP PARTITION CAST(tuple(CAST('AKb' AS FixedString(2, 'Base58')), 1) AS Nullable(Tuple(FixedString(2, 'Base58'), UInt8)));
SELECT k, id, label FROM t_fs_partition_nullable_tuple ORDER BY k, id;
INSERT INTO t_fs_partition_nullable_tuple VALUES ('AKb', 1, 'target');
ALTER TABLE t_fs_partition_nullable_tuple DROP PARTITION CAST(tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 1) AS Nullable(Tuple(Dynamic, UInt8)));
SELECT k, id, label FROM t_fs_partition_nullable_tuple ORDER BY k, id;
DROP TABLE t_fs_partition_nullable_tuple;

SELECT '-- A subquery that two sets share is parsed for each probe type';
WITH q AS (SELECT 'ABCD' AS x) SELECT 'ABCD' IN q, CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q;
WITH q AS (SELECT 'ABCD' AS x) SELECT CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q, 'ABCD' IN q;

SELECT '-- A text that two alternatives of a Variant accept is read as the represented FixedString of a nonconstant probe';
SELECT toString(k), k = '6162', k IN (SELECT '6162'), k IN ('6162') FROM (SELECT CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k) ORDER BY 1;

SELECT '-- The combinators Resample and Map read the parameter in the same way as the plain function';
SELECT sumMapFilteredResample([toFixedString('zz', 2)], 0, 1, 1)([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)], 0);
SELECT groupArrayInsertAtResample(toFixedString('zz', 2), 2, 0, 1, 1)(CAST('4k8' AS FixedString(2, 'Base58')), 1, 0);
SELECT sumMapFilteredMap([toFixedString('zz', 2)])(map('k', tuple([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)])));

SELECT '-- The aggregate description of the plan keeps the parameter that the function reads';
SELECT groupArrayInsertAt(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1) FROM cluster('test_cluster_two_shards_localhost', system.one) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 0, enable_analyzer = 1;
SELECT groupArrayInsertAt(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1) OVER () FROM system.one;

SELECT '-- Two constants of the same Variant type that hold different alternatives read the same subquery in their own way';
WITH q AS (SELECT '6162') SELECT CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q, CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q;
WITH q AS (SELECT '6162') SELECT CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q, CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) IN q;
SELECT '-- A numeric row of a Variant with a represented FixedString matches the text of the number';
SELECT toString(k), k = '6162', k IN (SELECT '6162') FROM (SELECT CAST(arrayJoin([toUInt64(6162), 6364]) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k) ORDER BY 1;
SELECT '-- Rows that hold the represented FixedString and the number match with equality and with a subquery';
SELECT toString(k), variantType(k), k = '6162', k IN (SELECT '6162') FROM (SELECT arrayJoin([CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)), CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)), CAST(toUInt64(1) AS Variant(FixedString(2, 'Hex'), UInt64))]) AS k) ORDER BY 2, 1 DESC;
SELECT '-- A text that is valid for only one alternative, a NULL, and a text that is valid for none';
SELECT toString(k), k IN (SELECT '123'), k IN (SELECT 'abcd'), k IN (SELECT CAST(NULL AS Nullable(String))) FROM (SELECT arrayJoin([CAST(toUInt64(123) AS Variant(FixedString(2, 'Hex'), UInt64)), CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64))]) AS k) ORDER BY 1;
SELECT k IN (SELECT 'zzzz') FROM (SELECT CAST(toUInt64(123) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k); -- { serverError INCORRECT_DATA }
SELECT '-- The combinator Tuple reads the parameter in the same way as the plain function';
SELECT groupArrayInsertAtTuple(toFixedString('zz', 2), 2)(tuple(CAST('4k8' AS FixedString(2, 'Base58'))), tuple(toUInt64(1)));
SELECT '-- ifNull and coalesce do not parse the rows that an ARRAY JOIN removes';
SELECT ifNull(s, CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT * FROM values('s Nullable(String), a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT coalesce(s, CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT * FROM values('s Nullable(String), a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT '-- A LowCardinality String is not parsed on the default value of its dictionary';
SELECT least(toLowCardinality(arrayJoin(['6162', '6364'])), CAST('6162' AS FixedString(2, 'Hex'))) ORDER BY 1;
SELECT greatest(toLowCardinality(arrayJoin(['6162', '6364'])), CAST('6162' AS FixedString(2, 'Hex'))) ORDER BY 1;
SELECT ifNull(toLowCardinality(arrayJoin(['6162', NULL])), CAST('6162' AS FixedString(2, 'Hex'))) ORDER BY 1;
SELECT coalesce(toLowCardinality(arrayJoin(['6162', NULL])), CAST('6162' AS FixedString(2, 'Hex'))) ORDER BY 1;
SELECT nullIf(toLowCardinality(arrayJoin(['6162', '6364'])), CAST('6162' AS FixedString(2, 'Hex'))) ORDER BY 1;
SELECT CASE 1 WHEN 1 THEN toLowCardinality(arrayJoin(['6162', '6364'])) ELSE CAST('6162' AS FixedString(2, 'Hex')) END ORDER BY 1;

SELECT '-- A numeric row of another type of the Variant matches the text of the number';
SELECT toString(k), variantType(k), k = '6162', k IN (SELECT '6162') FROM (SELECT CAST(arrayJoin([toFloat64(6162), 6364]) AS Variant(FixedString(2, 'Hex'), UInt64, Float64)) AS k) ORDER BY 1;
SELECT toString(k), variantType(k), k = '6162', k IN (SELECT '6162') FROM (SELECT arrayJoin([CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64, Float64)), CAST(toFloat64(6162) AS Variant(FixedString(2, 'Hex'), UInt64, Float64)), CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64, Float64))]) AS k) ORDER BY 2;

SELECT '-- INSERT VALUES reads a FixedString with a representation that a Dynamic or a Variant holds from its type, without templates of expressions too';
DROP TABLE IF EXISTS t_fs_values_dynamic;
CREATE TABLE t_fs_values_dynamic (id FixedString(2, 'Base58')) ENGINE = Memory;
INSERT INTO t_fs_values_dynamic SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic));
INSERT INTO t_fs_values_dynamic SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (CAST(CAST('4k8' AS FixedString(2, 'Base58')) AS Variant(FixedString(2, 'Base58'), UInt64)));
INSERT INTO t_fs_values_dynamic SETTINGS input_format_values_deduce_templates_of_expressions = 1 VALUES (CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic));
SELECT id, hex(id) FROM t_fs_values_dynamic ORDER BY id;
DROP TABLE t_fs_values_dynamic;

SELECT '-- Parquet and ORC keep the bytes of a FixedString with a representation that they store as a binary string';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr.parquet', Parquet, 'x FixedString(2, \'Base58\')') SELECT CAST('AKb' AS FixedString(2, 'Base58')) SETTINGS output_format_parquet_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr.parquet', Parquet, 'x FixedString(2, \'Base58\')');
SELECT hex(x) FROM file(currentDatabase() || '_03501_repr.parquet', Parquet, 'x FixedString(2)');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr_hex.parquet', Parquet, 'x FixedString(2, \'Hex\')') SELECT CAST('6162' AS FixedString(2, 'Hex')) SETTINGS output_format_parquet_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr_hex.parquet', Parquet, 'x FixedString(2, \'Hex\')');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr_array.parquet', Parquet, 'x Array(Nullable(FixedString(2, \'Base58\')))') SELECT [CAST('AKb' AS FixedString(2, 'Base58')), NULL] SETTINGS output_format_parquet_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x FROM file(currentDatabase() || '_03501_repr_array.parquet', Parquet, 'x Array(Nullable(FixedString(2, \'Base58\')))');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr.parquet', Parquet, 'x FixedString(2, \'Base58\')') SELECT CAST('AKb' AS FixedString(2, 'Base58')) SETTINGS output_format_parquet_fixed_string_as_fixed_byte_array = 1, engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr.parquet', Parquet, 'x FixedString(2, \'Base58\')');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr.orc', ORC, 'x FixedString(2, \'Base58\')') SELECT CAST('AKb' AS FixedString(2, 'Base58')) SETTINGS engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr.orc', ORC, 'x FixedString(2, \'Base58\')');

SELECT '-- A literal IN of a constant Variant or Dynamic member holding a represented FixedString is read by its type';
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT 'ABCD' = x, 'ABCD' IN (x), 'ABCD' IN (x, '6364');
WITH CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) AS x SELECT 'ABCD' = x, 'ABCD' IN (x), 'ABCD' IN (x, '6364');
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT s = x, s IN (x), s IN (x, '6566') FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);
WITH CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) AS x SELECT s = x, s IN (x), s IN (x, '6566') FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);

SELECT '-- A set of a subquery of several columns holds the pairs of different alternatives';
SELECT (k, n) = ('6162', '6162'), (k, n) IN (SELECT '6162', '6162'), (k, n) IN (SELECT '6162' AS a, '6162' AS b) FROM (SELECT CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k, CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)) AS n) ORDER BY 1 DESC;

SELECT '-- A Parquet Variant keeps the bytes of a represented FixedString';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr_variant.parquet', Parquet, 'x Variant(FixedString(2, \'Base58\'), UInt64)') SELECT CAST('AKb' AS Variant(FixedString(2, 'Base58'), UInt64)) SETTINGS engine_file_truncate_on_insert = 1;
SELECT x, hex(CAST(x AS FixedString(2))) FROM file(currentDatabase() || '_03501_repr_variant.parquet', Parquet, 'x Variant(FixedString(2, \'Base58\'), UInt64)');

SELECT '-- coalesce does not parse the rows that an earlier argument already gives';
SELECT coalesce(CAST('6162' AS Nullable(FixedString(2, 'Hex'))), s, CAST('6364' AS FixedString(2, 'Hex'))) FROM values('s Nullable(String)', ('zz')) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT coalesce(CAST('6162' AS Nullable(FixedString(2, 'Hex'))), s, CAST('6364' AS FixedString(2, 'Hex'))) FROM values('s Nullable(String)', ('zz')) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT coalesce(x, s, CAST('6364' AS FixedString(2, 'Hex'))) FROM values('x Nullable(FixedString(2, \'Hex\')), s Nullable(String)', ('6162', 'zz'), (NULL, '6566'), (NULL, NULL)) ORDER BY 1;

SELECT '-- INSERT VALUES gives the default to a NULL beside a represented FixedString that a Dynamic holds, with null_as_default';
DROP TABLE IF EXISTS t_fs_values_null_default;
CREATE TABLE t_fs_values_null_default (x Tuple(FixedString(2, 'Base58'), UInt8)) ENGINE = Memory;
INSERT INTO t_fs_values_null_default SETTINGS input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1 VALUES (tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), NULL));
SELECT x FROM t_fs_values_null_default;
DROP TABLE t_fs_values_null_default;

SELECT '-- Arrow and ArrowStream keep the bytes of a FixedString with a representation that they store as a binary string';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr.arrow', Arrow, 'x FixedString(2, \'Base58\')') SELECT CAST('AKb' AS FixedString(2, 'Base58')) SETTINGS output_format_arrow_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr.arrow', Arrow, 'x FixedString(2, \'Base58\')');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr.arrows', ArrowStream, 'x FixedString(2, \'Hex\')') SELECT CAST('6162' AS FixedString(2, 'Hex')) SETTINGS output_format_arrow_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_repr.arrows', ArrowStream, 'x FixedString(2, \'Hex\')');

SELECT '-- Parquet statistics of a FixedString with a representation are bytes: the top-K filter keeps the rows of the result';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_topk1.parquet', Parquet) SELECT if(number = 0, toFixedString('zz', 2), toFixedString('AA', 2)) AS x FROM numbers(1000) SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_03501_topk2.parquet', Parquet) SELECT toFixedString('yy', 2) AS x SETTINGS engine_file_truncate_on_insert = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_topk{1,2}.parquet', Parquet, 'x FixedString(2, \'Base58\')') ORDER BY x DESC LIMIT 3
SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_variable_length_types = 0, query_plan_max_limit_for_top_k_optimization = 1000, max_threads = 1, max_parsing_threads = 1;
SELECT x, hex(x) FROM file(currentDatabase() || '_03501_topk{1,2}.parquet', Parquet, 'x FixedString(2, \'Base58\')') ORDER BY x DESC LIMIT 3 SETTINGS use_top_k_dynamic_filtering = 0;

SELECT '-- A subquery set of a wide key that expands a Variant does not process the product of different sizes';
SELECT tuple(k, k, k, k, k, k, k, k, k) IN (SELECT '6162', '6162', '6162', '6162', '6162', '6162', '6162', '6162', '6162') FROM (SELECT CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k) ORDER BY 1 DESC SETTINGS max_rows_in_set = 1000, max_execution_time = 10;

SELECT '-- A Variant probe that holds a Tuple with a represented FixedString matches a subquery tuple of texts';
SELECT k = tuple('ABCD'), k IN (SELECT tuple('ABCD')) FROM (SELECT CAST(tuple(CAST(arrayJoin(['abcd', '6364']) AS FixedString(2, 'Hex'))) AS Variant(Tuple(FixedString(2, 'Hex')), UInt64)) AS k) ORDER BY 1 DESC, 2 DESC;

SELECT '-- A constant branch is not parsed if no selected row takes it';
SELECT if(number < 2, CAST('6162' AS FixedString(2, 'Hex')), 'zz') FROM numbers(2) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT multiIf(number < 2, CAST('6162' AS FixedString(2, 'Hex')), number < 5, 'zz', CAST('6364' AS FixedString(2, 'Hex'))) FROM numbers(2) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT ifNull(CAST('6162' AS Nullable(FixedString(2, 'Hex'))), 'zz') FROM numbers(2) SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT '-- A constant argument that no row needs is not parsed by coalesce';
SELECT coalesce(CAST(materialize('6162') AS Nullable(FixedString(2, 'Hex'))), CAST('zz' AS Nullable(String)), CAST('6364' AS FixedString(2, 'Hex')));

SELECT '-- ORC and Arrow read the bytes of a FixedString with a representation that a Variant holds';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_variant.orc', ORC) SELECT CAST('AKb' AS Variant(FixedString(2, 'Base58'), UInt64)) AS x SETTINGS engine_file_truncate_on_insert = 1;
SELECT x, hex(CAST(x AS FixedString(2))) FROM file(currentDatabase() || '_03501_variant.orc', ORC, 'x Variant(FixedString(2, \'Base58\'), UInt64)');
INSERT INTO FUNCTION file(currentDatabase() || '_03501_variant.arrow', Arrow) SELECT CAST('AKb' AS Variant(FixedString(2, 'Base58'), UInt64)) AS x SETTINGS output_format_arrow_fixed_string_as_fixed_byte_array = 0, engine_file_truncate_on_insert = 1;
SELECT x, hex(CAST(x AS FixedString(2))) FROM file(currentDatabase() || '_03501_variant.arrow', Arrow, 'x Variant(FixedString(2, \'Base58\'), UInt64)');

SELECT '-- A Variant probe that holds a Map with a represented FixedString matches a subquery map of texts';
SELECT k = map('ABCD', 1), k IN (SELECT map('ABCD', 1)), k IN (map('ABCD', 1)) FROM (SELECT CAST(map(CAST(arrayJoin(['abcd', '6364']) AS FixedString(2, 'Hex')), 1) AS Variant(Map(FixedString(2, 'Hex'), UInt8), UInt64)) AS k) ORDER BY 1 DESC, 2 DESC, 3 DESC;

SELECT '-- ORC reads the bytes of a map key that is a FixedString with a representation';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_map.orc', ORC) SELECT map(CAST('AKb' AS FixedString(2, 'Base58')), toUInt64(1)) AS x SETTINGS engine_file_truncate_on_insert = 1;
SELECT x, hex(mapKeys(x)[1]) FROM file(currentDatabase() || '_03501_map.orc', ORC, 'x Map(FixedString(2, \'Base58\'), UInt64)');

SELECT '-- The default of a dictionary attribute holds bytes: the inverse lookup keeps its value';
DROP DICTIONARY IF EXISTS d_fs_repr_default;
CREATE DICTIONARY d_fs_repr_default (id UInt64, a Array(FixedString(2, 'Base58')) DEFAULT ['AKb']) PRIMARY KEY id SOURCE(NULL()) LIFETIME(0) LAYOUT(HASHED());
SELECT dictGet('d_fs_repr_default', 'a', number) IN ([CAST('AKb' AS FixedString(2, 'Base58'))]) FROM numbers(1) SETTINGS optimize_inverse_dictionary_lookup = 0;
SELECT dictGet('d_fs_repr_default', 'a', number) IN ([CAST('AKb' AS FixedString(2, 'Base58'))]) FROM numbers(1) SETTINGS optimize_inverse_dictionary_lookup = 1;
DROP DICTIONARY d_fs_repr_default;

SELECT '-- A Variant in a Tuple of the probe: the subquery tuple is read by element, in every alternative';
SELECT k = tuple('6162'), k IN (SELECT tuple('6162')), k IN (tuple('6162')) FROM (SELECT tuple(CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64))) AS k) ORDER BY 1 DESC, 2 DESC, 3 DESC;

SELECT '-- A simple CASE does not parse the placeholder of the unused rows of a lazy ELSE';
SELECT CASE s WHEN '6162' THEN CAST('6162' AS FixedString(2, 'Hex')) ELSE lower(s) END FROM (SELECT arrayJoin(['6162', '6364']) AS s) ORDER BY 1;

SELECT '-- A parameter that holds a represented FixedString keeps the instants of a DST overlap';
SELECT arrayMap(x -> toUnixTimestamp(x.2), groupArrayInsertAt(tuple(CAST('6162' AS FixedString(2, 'Hex')), toDateTime(1636266600, 'America/New_York')), 2)(tuple(CAST('6364' AS FixedString(2, 'Hex')), toDateTime(1636266600, 'America/New_York')), 1));
SELECT arrayMap(x -> toUnixTimestamp64Milli(x.2), groupArrayInsertAt(tuple(CAST('6162' AS FixedString(2, 'Hex')), toDateTime64(1636266600.123, 3, 'America/New_York')), 2)(tuple(CAST('6364' AS FixedString(2, 'Hex')), toDateTime64(1636266600.123, 3, 'America/New_York')), 1));

SELECT '-- An Array or a Map of Variant in the probe: the subquery container is read in every alternative';
SELECT k IN (SELECT ['6162']), k IN (['6162']) FROM (SELECT [CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64))] AS k) ORDER BY 1 DESC, 2 DESC;
SELECT k IN (SELECT map('a', '6162')), k IN (map('a', '6162')) FROM (SELECT map('a', CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64))) AS k) ORDER BY 1 DESC, 2 DESC;

SELECT '-- A simple CASE does not parse an unused constant THEN value';
SELECT CASE number WHEN 0 THEN 'zz' ELSE CAST('6162' AS FixedString(2, 'Hex')) END FROM numbers(1, 2) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT CASE number WHEN 0 THEN 'zz' ELSE CAST('6162' AS FixedString(2, 'Hex')) END FROM numbers(1, 2) SETTINGS short_circuit_function_evaluation = 'disable';

SELECT '-- A constant condition does not parse the rows of a replicated column that the query does not use';
SELECT if(1, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT multiIf(1, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;

SELECT '-- A date-time in a Variant of a parameter keeps its instant';
SELECT arrayMap(x -> toUnixTimestamp(variantElement(x.2, $$DateTime('America/New_York')$$)), groupArrayInsertAt(tuple(CAST('6162' AS FixedString(2, 'Hex')), CAST(toDateTime(1636266600, 'America/New_York') AS Variant(DateTime('America/New_York'), UInt64))), 2)(tuple(CAST('6364' AS FixedString(2, 'Hex')), CAST(toDateTime(1636266600, 'America/New_York') AS Variant(DateTime('America/New_York'), UInt64))), 1));

SELECT '-- A Dynamic needle that holds a represented FixedString is searched by its bytes';
SELECT 'ABCD' = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), has(['ABCD'], CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)), indexOf(['ABCD'], CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)), countEqual(['ABCD'], CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic));
SELECT arrayExists(x -> x = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), ['ABCD']) SETTINGS optimize_rewrite_array_exists_to_has = 0;
SELECT arrayExists(x -> x = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), ['ABCD']) SETTINGS optimize_rewrite_array_exists_to_has = 1;
SELECT has(['ABCD', '0102'], d), indexOf(['0102', 'ABCD'], d), countEqual(['ABCD', 'abcd', '0102'], d) FROM (SELECT arrayJoin([CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), CAST('ABCD' AS Dynamic), CAST(1 AS Dynamic), NULL::Dynamic]) AS d) ORDER BY 1 DESC, 2 DESC, 3 DESC;

SELECT '-- An Array of Tuple of Variant in the probe: the subquery elements are read like the literal';
SELECT k IN (SELECT [tuple('6162')]), k IN ([tuple('6162')]) FROM (SELECT [tuple(CAST(CAST(arrayJoin(['6162', '6364']) AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)))] AS k) ORDER BY 1 DESC, 2 DESC;

SELECT '-- An Array of Dynamic that holds a represented FixedString is searched by the bytes of the needle';
SELECT CAST('ABCD' AS Dynamic) = CAST('abcd' AS FixedString(2, 'Hex')), has([CAST('ABCD' AS Dynamic)], CAST('abcd' AS FixedString(2, 'Hex'))), indexOf([CAST('ABCD' AS Dynamic)], CAST('abcd' AS FixedString(2, 'Hex'))), countEqual([CAST('ABCD' AS Dynamic)], CAST('abcd' AS FixedString(2, 'Hex')));
SELECT has([CAST(1 AS Dynamic), CAST('6162' AS Dynamic)], CAST('6162' AS FixedString(2, 'Hex'))), has([CAST(1 AS Dynamic)], CAST('6162' AS FixedString(2, 'Hex')));

SELECT '-- A nested Dynamic needle without a represented FixedString is searched as before';
SELECT has([[CAST(1 AS Dynamic)]], CAST([CAST(1 AS Dynamic)] AS Dynamic));

SELECT '-- The index of a String column is not used for a Dynamic constant that holds a represented FixedString';
DROP TABLE IF EXISTS t_fs_repr_dynamic_bloom;
CREATE TABLE t_fs_repr_dynamic_bloom (s Array(String), v UInt64, INDEX idx s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_repr_dynamic_bloom VALUES (['ABCD'], 1), (['6364'], 2);
SELECT v FROM t_fs_repr_dynamic_bloom WHERE has(s, CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)) ORDER BY v;
SELECT v FROM t_fs_repr_dynamic_bloom WHERE has(s, CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)) ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_repr_dynamic_bloom;

SELECT '-- A typed default of arrayReduce is not parsed a second time';
SELECT arrayReduce($$groupArrayInsertAt(CAST('AKb' AS FixedString(2, 'Base58')), 2)$$, [CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);

SELECT '-- A query parameter keeps the instant of a date-time next to a represented FixedString';
SET param_p = '(\'6162\',1636266600)';
SELECT toUInt32(tupleElement({p:Tuple(FixedString(2, 'Hex'), DateTime('America/New_York'))}, 2));
SET param_p = '(\'6162\',1636266600.123)';
SELECT toUnixTimestamp64Milli(tupleElement({p:Tuple(FixedString(2, 'Hex'), DateTime64(3, 'America/New_York'))}, 2));

SELECT '-- values converts a float next to a Dynamic that holds a represented FixedString';
SELECT * FROM values('v Tuple(String, Float32)', tuple(CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), toFloat64(0.1)));

SELECT '-- A Dynamic needle and a Dynamic haystack, or a Dynamic String needle and a represented haystack';
SELECT CAST('ABCD' AS Dynamic) = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), has([CAST('ABCD' AS Dynamic)], CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic));
SELECT CAST('ABCD' AS Dynamic) = CAST('abcd' AS FixedString(2, 'Hex')), has([CAST('abcd' AS FixedString(2, 'Hex'))], CAST('ABCD' AS Dynamic)), indexOf([CAST('abcd' AS FixedString(2, 'Hex'))], CAST('ABCD' AS Dynamic));

SELECT '-- An Array(Dynamic) searched for a composite represented value';
SELECT has([CAST(['ABCD'] AS Dynamic)], [CAST('abcd' AS FixedString(2, 'Hex'))]), CAST(['ABCD'] AS Dynamic) = [CAST('abcd' AS FixedString(2, 'Hex'))];

SELECT '-- indexOfAssumeSorted reads the array in the order of the text, not of the bytes';
SELECT indexOf(['ABCD', 'aaaa', 'bbbb'], CAST('ABCD' AS FixedString(2, 'Hex'))), indexOfAssumeSorted(['ABCD', 'aaaa', 'bbbb'], CAST('ABCD' AS FixedString(2, 'Hex')));

SELECT '-- The default of an arrayReduce that is a raw FixedString is read through the type of the arguments';
SELECT arrayReduce($$groupArrayInsertAt(toFixedString('zz', 2), 2)$$, [CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT arrayReduce($$groupArrayInsertAt(CAST('7a7a' AS FixedString(2, 'Hex')), 2)$$, [toFixedString('ab', 2)], [toUInt64(1)]);

SELECT '-- A carrier is converted with the policy of the caller for every leaf';
SELECT * FROM values('v Tuple(String, UInt8)', tuple(CAST([CAST(1 AS Dynamic)] AS Dynamic), toUInt64(256))); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT [tuple(CAST('6162' AS FixedString(2, 'Hex')), toDecimal64('33.3', 1))] IN ([tuple(CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), toDecimal64('33.33', 2))]);

SELECT '-- The text bloom indexes do not prune the granules of a represented FixedString';
DROP TABLE IF EXISTS t_fs_repr_text_index;
CREATE TABLE t_fs_repr_text_index (s FixedString(2, 'Hex'), t String, v UInt8, INDEX ix s TYPE ngrambf_v1(2, 1024, 3, 0) GRANULARITY 1, INDEX iy t TYPE ngrambf_v1(2, 1024, 3, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_repr_text_index VALUES ('6162', 'ABCD', 1), ('6364', '0102', 2);
SELECT s FROM t_fs_repr_text_index WHERE s = '6162';
SELECT s FROM t_fs_repr_text_index WHERE s IN ('6162');
SELECT v FROM t_fs_repr_text_index WHERE t = CAST('abcd' AS FixedString(2, 'Hex'));
SELECT v FROM t_fs_repr_text_index WHERE t IN (CAST('abcd' AS FixedString(2, 'Hex')));
DROP TABLE t_fs_repr_text_index;

SELECT '-- A Parquet variant is read into a JSON typed path as the bytes of the identifier';
INSERT INTO FUNCTION file(currentDatabase() || '_03501_repr_json.parquet', Parquet) SELECT CAST(map('id', CAST('AKb' AS FixedString(2, 'Base58'))) AS Dynamic) AS j SETTINGS engine_file_truncate_on_insert = 1;
SELECT j.id, hex(j.id) FROM file(currentDatabase() || '_03501_repr_json.parquet', Parquet, $$j JSON(id FixedString(2, 'Base58'))$$);
SELECT hex(j.id) FROM file(currentDatabase() || '_03501_repr_json.parquet', Parquet, $$j JSON(id FixedString(2))$$);

SELECT '-- A Tuple of Dynamic that holds a represented FixedString is searched by its bytes';
WITH tuple(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)) AS x SELECT tuple('ABCD') = x, has([tuple('ABCD')], x), indexOf([tuple('ABCD')], x), countEqual([tuple('ABCD')], x);
WITH tuple(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)) AS x SELECT arrayExists(t -> t = x, [tuple('ABCD')]) SETTINGS optimize_rewrite_array_exists_to_has = 0;
WITH tuple(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)) AS x SELECT arrayExists(t -> t = x, [tuple('ABCD')]) SETTINGS optimize_rewrite_array_exists_to_has = 1;

SELECT '-- A represented key of a Map lookup does not use the text bloom index';
DROP TABLE IF EXISTS t_fs_repr_map_text_index;
CREATE TABLE t_fs_repr_map_text_index (m Map(String, String), v UInt8, INDEX ix mapKeys(m) TYPE ngrambf_v1(2, 1024, 3, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_repr_map_text_index VALUES (map('ABCD', 'hit'), 1), (map('6364', 'miss'), 2);
SELECT v FROM t_fs_repr_map_text_index WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 'hit';
SELECT v FROM t_fs_repr_map_text_index WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 'hit' SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_repr_map_text_index;

SELECT '-- A raw FixedString next to a represented one keeps its bytes in a literal IN set';
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS x, tuple(x, x) AS a, tuple(CAST(x AS Dynamic), toFixedString('zz', 2)) AS b SELECT a = b, [a] IN ([b]);

SELECT '-- A nullable needle does not match the NULL of an element that cannot be read';
SELECT has([CAST('abcd' AS Dynamic)], CAST(NULL AS Nullable(FixedString(2, 'Hex')))), indexOf([CAST('abcd' AS Dynamic)], CAST(NULL AS Nullable(FixedString(2, 'Hex')))), countEqual([CAST('abcd' AS Dynamic)], CAST(NULL AS Nullable(FixedString(2, 'Hex'))));
SELECT has([CAST('zz' AS Dynamic)], CAST(NULL AS Nullable(FixedString(2, 'Hex')))), has([CAST('zz' AS Dynamic), NULL::Dynamic], CAST(NULL AS Nullable(FixedString(2, 'Hex')))), has([CAST('zz' AS Dynamic), CAST('6162' AS Dynamic)], CAST('6162' AS Nullable(FixedString(2, 'Hex'))));

SELECT '-- A represented FixedString held by Dynamic is converted to a raw FixedString by its bytes';
SELECT hex(v) FROM values('v FixedString(2)', CAST(CAST('11' AS FixedString(2, 'Base58')) AS Dynamic));
SELECT hex(CAST(CAST(CAST('11' AS FixedString(2, 'Base58')) AS Dynamic) AS FixedString(2)));

SELECT '-- A represented key held by Dynamic does not use the bloom_filter index of the keys of a Map';
DROP TABLE IF EXISTS t_fs_repr_map_bloom;
CREATE TABLE t_fs_repr_map_bloom (m Map(String, String), v UInt8, INDEX ix mapKeys(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_repr_map_bloom VALUES (map('ABCD', 'hit'), 1), (map('6364', 'miss'), 2);
SELECT v FROM t_fs_repr_map_bloom WHERE m[CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)] = 'hit';
SELECT v FROM t_fs_repr_map_bloom WHERE m[CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic)] = 'hit' SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_repr_map_bloom;

SELECT '-- The other leaves of a carrier keep their own conversion in INSERT VALUES';
DROP TABLE IF EXISTS t_fs_repr_values_policy;
CREATE TABLE t_fs_repr_values_policy (x Tuple(String, Nullable(UInt8))) ENGINE = Memory;
INSERT INTO t_fs_repr_values_policy SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES (tuple(CAST([CAST(1 AS Dynamic)] AS Dynamic), toUInt64(257)));
SELECT x FROM t_fs_repr_values_policy;
DROP TABLE t_fs_repr_values_policy;

SELECT '-- indexOf keeps the position of the elements that cannot be read as the needle';
SELECT indexOf([CAST(toUInt64(1) AS Dynamic), CAST('ABCD' AS Dynamic)], CAST('abcd' AS FixedString(2, 'Hex'))), indexOf([CAST(toUInt64(1) AS Dynamic), CAST('ab' AS Dynamic)], toFixedString('ab', 2));

SELECT '-- A Date next to a represented FixedString in values';
SELECT * FROM values('v Tuple(String, Date)', tuple(CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), toDate('2026-12-06')));
SELECT * FROM values('v Tuple(String, Date32)', tuple(CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), toDate32('2026-12-06')));

SELECT '-- A literal IN on a Variant that mixes a represented FixedString and a numeric alternative';
SELECT toString(k), variantType(k), k = '6162', k IN ('6162'), k IN (SELECT '6162'), k IN ('6162', 'x4'), k IN ['6162']
FROM
(
    SELECT CAST(arrayJoin([
        CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)),
        CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64)),
        CAST(toUInt64(1) AS Variant(FixedString(2, 'Hex'), UInt64))
    ]) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k
)
ORDER BY variantType(k), toString(k) DESC;
SELECT toString(k), variantType(k), k = '6162', k IN ('6162'), k IN (SELECT '6162')
FROM
(
    SELECT CAST(arrayJoin([
        CAST(toFloat64(6162) AS Variant(FixedString(2, 'Hex'), Float64)),
        CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), Float64))
    ]) AS Variant(FixedString(2, 'Hex'), Float64)) AS k
)
ORDER BY variantType(k), toString(k) DESC;

SELECT '-- The same in a multi-column key';
SELECT variantType(k), (k, 1) IN (('6162', 1)), (k, 1) = ('6162', 1), (k, 1) IN (SELECT '6162', 1)
FROM
(
    SELECT CAST(arrayJoin([
        CAST(toUInt64(6162) AS Variant(FixedString(2, 'Hex'), UInt64)),
        CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Variant(FixedString(2, 'Hex'), UInt64))
    ]) AS Variant(FixedString(2, 'Hex'), UInt64)) AS k
)
ORDER BY variantType(k);
