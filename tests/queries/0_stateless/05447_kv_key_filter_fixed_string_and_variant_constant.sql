-- Tags: zookeeper, no-ordinary-database, no-fasttest, use-rocksdb
-- no-fasttest: rocksdb is not enabled in fasttest.

-- A key lookup narrows the candidates, so the keys it looks up must include every stored key `=` matches.
-- `String` compares with `FixedString` zero-padded, and a `Variant` or `Dynamic` constant converts as the
-- value it holds.

DROP TABLE IF EXISTS t_kv_str;
CREATE TABLE t_kv_str (key String, id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_str VALUES ('V0', 0), ('V0\0', 1), ('V0\0\0', 2), ('V0X', 3), ('X', 4);

SELECT count() FROM t_kv_str WHERE key = toFixedString('V0', 3);
SELECT count() FROM t_kv_str WHERE key = toFixedString('V0', 2);
SELECT count() FROM t_kv_str WHERE key = CAST(toFixedString('V0', 3) AS LowCardinality(Nullable(FixedString(3))));
SELECT count() FROM t_kv_str WHERE key = CAST(toFixedString('V0', 3) AS Variant(FixedString(3), UInt64));
SELECT count() FROM t_kv_str WHERE key = CAST(toFixedString('V0', 3) AS Dynamic);
SELECT count() FROM t_kv_str WHERE key = CAST(toFixedString('V0', 3) AS Dynamic(max_types = 0));

-- A `FixedString` constant is not a lookup; a `Dynamic` holding a `String` still is.
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_str WHERE key = toFixedString('V0', 3)) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_str WHERE key = CAST('V0' AS Dynamic)) WHERE explain ILIKE '%ReadType%';
SELECT count() FROM t_kv_str WHERE key = CAST('V0' AS Variant(Int64, String));
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_str WHERE key = CAST('V0' AS Variant(Int64, String))) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_str WHERE key = CAST('V0' AS Dynamic(max_types = 0))) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_str;

-- A `Variant` or `Dynamic` constant converts with the type of the value it holds.
DROP TABLE IF EXISTS t_kv_enum;
CREATE TABLE t_kv_enum (key String, id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_enum VALUES ('a', 0), ('1', 1);

SELECT count() FROM t_kv_enum WHERE key = CAST(CAST('a' AS Enum8('a' = 1, 'b' = 2)) AS Dynamic);
SELECT count() FROM t_kv_enum WHERE key = CAST(CAST('a' AS Enum8('a' = 1, 'b' = 2)) AS Variant(Enum8('a' = 1, 'b' = 2), UInt64));

DROP TABLE t_kv_enum;

DROP TABLE IF EXISTS t_kv_date;
CREATE TABLE t_kv_date (key DateTime('UTC'), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_date VALUES ('2020-01-01 00:00:00', 0), ('2020-01-02 00:00:00', 1);

SELECT count() FROM t_kv_date WHERE key = CAST(toDate('2020-01-01') AS Dynamic);
SELECT count() FROM t_kv_date WHERE key = CAST(toDate('2020-01-01') AS Variant(Date, String));
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_date WHERE key = CAST(toDate('2020-01-01') AS Dynamic)) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_date;

-- A composite primary key.
DROP TABLE IF EXISTS t_kv_pair;
CREATE TABLE t_kv_pair (a String, b String, id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY (a, b);
INSERT INTO t_kv_pair VALUES ('x', 'V0', 0), ('x', 'V0\0', 1), ('x', 'V0X', 2);

SELECT count() FROM t_kv_pair WHERE a = 'x' AND b = toFixedString('V0', 3);
SELECT count() FROM t_kv_pair WHERE (a, b) = (SELECT ('x', toFixedString('V0', 3)));
SELECT count() FROM t_kv_pair WHERE (a, b) = CAST(('x', toFixedString('V0', 3)) AS Dynamic);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_pair WHERE (a, b) = CAST(('x', 'V0') AS Dynamic)) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_pair WHERE (a, b) = CAST(('x', 'V0') AS Variant(Tuple(String, String), UInt64))) WHERE explain ILIKE '%ReadType%';
SELECT count() FROM t_kv_pair WHERE (a, b) = CAST(('x', CAST(toFixedString('V0', 3) AS Dynamic)) AS Dynamic);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_pair WHERE (a, b) = CAST((CAST('x' AS Dynamic), 'V0') AS Dynamic)) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_pair WHERE (a, b) = CAST((CAST('x' AS Variant(String, UInt64)), 'V0') AS Variant(Tuple(Variant(String, UInt64), String), UInt64))) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_pair;

DROP TABLE IF EXISTS t_kv_pair_date;
CREATE TABLE t_kv_pair_date (d DateTime('UTC'), x UInt64, id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY (d, x);
INSERT INTO t_kv_pair_date VALUES ('2020-01-01 00:00:00', 1, 0), ('2020-01-02 00:00:00', 1, 1);

SELECT count() FROM t_kv_pair_date WHERE (d, x) = (SELECT (CAST(toDate('2020-01-01') AS Dynamic), 1));
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_pair_date WHERE (d, x) = (SELECT (CAST(toDate('2020-01-01') AS Dynamic), 1))) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_pair_date;

-- A key column of a composite type.
DROP TABLE IF EXISTS t_kv_tuple;
CREATE TABLE t_kv_tuple (key Tuple(String, UInt32), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_tuple VALUES (('V0', 1), 0), (('V0\0', 1), 1), (('V0X', 1), 2);

SELECT count() FROM t_kv_tuple WHERE key = (toFixedString('V0', 3), 1);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_tuple WHERE key = ('V0', 1)) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_tuple WHERE key = '(\'V0\', 1)') WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_tuple;

DROP TABLE IF EXISTS t_kv_tuple_date;
CREATE TABLE t_kv_tuple_date (key Tuple(DateTime('UTC'), UInt32), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_tuple_date VALUES (('2020-01-01 00:00:00', 1), 0);

SELECT count() FROM t_kv_tuple_date WHERE key = (toDate('2020-01-01'), 1);

DROP TABLE t_kv_tuple_date;

DROP TABLE IF EXISTS t_kv_array;
CREATE TABLE t_kv_array (key Array(String), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_array VALUES (['V0'], 0), (['V0\0'], 1);

SELECT count() FROM t_kv_array WHERE key = [toFixedString('V0', 3)];
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array WHERE key = ['V0']) WHERE explain ILIKE '%ReadType%';
SELECT count() FROM t_kv_array WHERE key = '[\'V0\']';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array WHERE key = '[\'V0\']') WHERE explain ILIKE '%ReadType%';
SELECT count() FROM t_kv_array WHERE key = [CAST('V0' AS Enum8('V0' = 1))];
SELECT count() FROM t_kv_array WHERE key = CAST([CAST('V0' AS Enum8('V0' = 1))] AS Dynamic);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array WHERE key = [CAST('V0' AS Enum8('V0' = 1))]) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_array;

DROP TABLE IF EXISTS t_kv_array_date;
CREATE TABLE t_kv_array_date (key Array(Date), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_array_date VALUES (['2020-01-01'], 0), (['2020-01-02'], 1);

SELECT count() FROM t_kv_array_date WHERE key = [toDate32('2020-01-01')];
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array_date WHERE key = [toDate32('2020-01-01')]) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_array_date;

DROP TABLE IF EXISTS t_kv_array_datetime64;
CREATE TABLE t_kv_array_datetime64 (key Array(DateTime64(3, 'UTC')), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_array_datetime64 VALUES (['2020-01-01 00:00:00.123'], 0), (['2020-01-02 00:00:00.123'], 1);

SELECT count() FROM t_kv_array_datetime64 WHERE key = [toDateTime64('2020-01-01 00:00:00.123000', 6, 'UTC')];
SELECT count() FROM t_kv_array_datetime64 WHERE key = [toDateTime64('2020-01-01 00:00:00.123456', 6, 'UTC')];
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array_datetime64 WHERE key = [toDateTime64('2020-01-01 00:00:00.123000', 6, 'UTC')]) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_array_datetime64;

DROP TABLE IF EXISTS t_kv_array_time64;
CREATE TABLE t_kv_array_time64 (key Array(Time64(3)), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_array_time64 VALUES (['-00:00:01.500'], 0), (['00:00:02.000'], 1);

SELECT count() FROM t_kv_array_time64 WHERE key = [toTime64('-00:00:01.500000', 6)];
SELECT count() FROM t_kv_array_time64 WHERE key = [toTime64('-00:00:01.500001', 6)];
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_array_time64 WHERE key = [toTime64('-00:00:01.500000', 6)]) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_array_time64;

DROP TABLE IF EXISTS t_kv_tuple_fixed_string;
CREATE TABLE t_kv_tuple_fixed_string (key Tuple(FixedString(3), UInt8), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_tuple_fixed_string VALUES (('a', 1), 0), (('b', 1), 1);

SELECT count() FROM t_kv_tuple_fixed_string WHERE key = (toFixedString('a', 2), 1);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_tuple_fixed_string WHERE key = (toFixedString('a', 2), 1)) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_tuple_fixed_string;

DROP TABLE IF EXISTS t_kv_map;
CREATE TABLE t_kv_map (key Map(String, DateTime('UTC')), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_map VALUES (map('a', '2020-01-01 00:00:00'), 0);

SELECT count() FROM t_kv_map WHERE key = map('a', toDate('2020-01-01'));
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_map WHERE key = map('a', toDateTime('2020-01-01 00:00:00', 'UTC'))) WHERE explain ILIKE '%ReadType%';
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_map WHERE key = '{\'a\':\'2020-01-01 00:00:00\'}') WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_map;

-- A text constant is parsed into a composite key type, also inside a composite constant.
DROP TABLE IF EXISTS t_kv_nested;
CREATE TABLE t_kv_nested (key Tuple(Array(UInt32), String), id UInt64) ENGINE = EmbeddedRocksDB PRIMARY KEY key;
INSERT INTO t_kv_nested VALUES (([1, 2], 'a'), 0), (([3], 'b'), 1);

SELECT count() FROM t_kv_nested WHERE key = ('[1, 2]', 'a');
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT count() FROM t_kv_nested WHERE key = ('[1, 2]', 'a')) WHERE explain ILIKE '%ReadType%';

DROP TABLE t_kv_nested;

-- The shape the AST fuzzer found.
DROP TABLE IF EXISTS t_keeper_map;
CREATE TABLE t_keeper_map (id UInt64, v LowCardinality(String)) ENGINE = KeeperMap('/' || currentDatabase() || '/05447_kv_key_filter_fixed_string_and_variant_constant') PRIMARY KEY v;
INSERT INTO t_keeper_map VALUES (0, 'V0'), (1, 'V0\0'), (2, 'V0\0\0'), (3, 'V0X'), (4, 'X');

SELECT count() FROM t_keeper_map WHERE v = CAST(toFixedString('V0', 3) AS Dynamic);

DROP TABLE t_keeper_map;
