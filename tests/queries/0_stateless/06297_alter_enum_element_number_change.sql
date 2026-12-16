-- An ALTER must not change the number of an Enum element: https://github.com/ClickHouse/ClickHouse/issues/116182

DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS t2;
DROP TABLE IF EXISTS t3;
DROP TABLE IF EXISTS t4;
DROP TABLE IF EXISTS t5;
DROP TABLE IF EXISTS t5b;
DROP TABLE IF EXISTS t6;
DROP TABLE IF EXISTS t7;

-- MergeTree, the issue's example
CREATE TABLE orders (id UInt32, status Enum8('new' = 1, 'shipped' = 2, 'cancelled' = 3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO orders VALUES (1, 'new'), (2, 'shipped'), (3, 'cancelled');
ALTER TABLE orders MODIFY COLUMN status Enum8('new' = 9, 'shipped' = 2, 'cancelled' = 3); -- { serverError CANNOT_CONVERT_TYPE }
SELECT '1', * FROM orders ORDER BY id;
SELECT '1', type FROM system.columns WHERE database = currentDatabase() AND table = 'orders' AND name = 'status';
SELECT '1', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'orders';

-- MergeTree, both orders of the elements by number, and a width change
CREATE TABLE t2 (e Enum16('z' = 1, 'a' = 2)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t2 VALUES ('a');
ALTER TABLE t2 MODIFY COLUMN e Enum8('a' = 1, 'b' = 2); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t2 MODIFY COLUMN e Enum16('a' = 1, 'z' = 2); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t2 MODIFY COLUMN e Enum16('z' = 1, 'a' = 2, 'b' = 3) SETTINGS mutations_sync = 2;
ALTER TABLE t2 MODIFY COLUMN e Enum8('z' = 1, 'a' = 2, 'b' = 3) SETTINGS mutations_sync = 2;
SELECT '2', e FROM t2;

-- MergeTree, an element renamed and its name added back with another number in a second ALTER
CREATE TABLE t3 (e Enum8('a' = 1)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t3 VALUES ('a');
ALTER TABLE t3 MODIFY COLUMN e Enum8('b' = 1) SETTINGS mutations_sync = 2;
ALTER TABLE t3 MODIFY COLUMN e ADD ENUM VALUES ('a' = 2) SETTINGS mutations_sync = 2;
SELECT '3', e FROM t3;

-- Memory
CREATE TABLE t4 (e Enum8('new' = 1, 'shipped' = 2)) ENGINE = Memory;
INSERT INTO t4 VALUES ('shipped');
ALTER TABLE t4 MODIFY COLUMN e Enum8('new' = 9, 'shipped' = 2); -- { serverError CANNOT_CONVERT_TYPE }
SELECT '4', e FROM t4;

-- Memory, Enum inside other types
SET allow_suspicious_variant_types = 1;
CREATE TABLE t5
(
    n Nullable(Enum8('a' = 1, 'b' = 2)),
    p Enum8('a' = 1, 'b' = 2),
    arr Array(Enum8('a' = 1, 'b' = 2)),
    m Map(String, Enum8('a' = 1, 'b' = 2)),
    mk Map(Enum8('a' = 1, 'b' = 2), UInt8),
    t Tuple(x Enum8('a' = 1, 'b' = 2), y UInt8),
    v Variant(Enum8('a' = 1, 'b' = 2), String)
) ENGINE = Memory;
INSERT INTO t5 VALUES ('b', 'b', ['b'], {'k': 'b'}, {'b': 1}, ('b', 1), 'b'::Enum8('a' = 1, 'b' = 2));
ALTER TABLE t5 MODIFY COLUMN n Nullable(Enum8('b' = 1, 'a' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN n Enum8('b' = 1, 'a' = 2); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN p Nullable(Enum8('b' = 1, 'a' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN arr Array(Enum8('b' = 1, 'a' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN arr Array(Nullable(Enum8('b' = 1, 'a' = 2))); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN m Map(String, Enum8('b' = 1, 'a' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN mk Map(Enum8('b' = 1, 'a' = 2), UInt8); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN t Tuple(x Enum8('b' = 1, 'a' = 2), y UInt8); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN v Enum8('b' = 1, 'a' = 2); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5 MODIFY COLUMN mk Array(Tuple(Enum8('b' = 1, 'a' = 2), UInt8)); -- { serverError CANNOT_CONVERT_TYPE }

CREATE TABLE t5b (at Array(Tuple(Enum8('a' = 1, 'b' = 2), UInt8)), ta Tuple(Array(Enum8('a' = 1, 'b' = 2)), Array(UInt8))) ENGINE = Memory;
INSERT INTO t5b VALUES ([('b', 1)], (['b'], [1]));
ALTER TABLE t5b MODIFY COLUMN at Map(Enum8('b' = 1, 'a' = 2), UInt8); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t5b MODIFY COLUMN ta Map(Enum8('b' = 1, 'a' = 2), UInt8); -- { serverError CANNOT_CONVERT_TYPE }
SELECT '5b', * FROM t5b;

ALTER TABLE t5 MODIFY COLUMN n Nullable(Enum8('a' = 1, 'b' = 2, 'c' = 3));
ALTER TABLE t5 MODIFY COLUMN arr Array(Enum8('a' = 1, 'b' = 2, 'c' = 3));
ALTER TABLE t5 MODIFY COLUMN m Map(String, Enum8('a' = 1, 'b' = 2, 'c' = 3));
ALTER TABLE t5 MODIFY COLUMN mk Map(Enum8('a' = 1, 'b' = 2, 'c' = 3), UInt8);
ALTER TABLE t5 MODIFY COLUMN t Tuple(x Enum8('a' = 1, 'b' = 2, 'c' = 3), y UInt8);
ALTER TABLE t5 MODIFY COLUMN p Nullable(Enum8('a' = 1, 'b' = 2, 'c' = 3));
SELECT '5', * FROM t5;

-- MergeTree, a typed JSON path
CREATE TABLE t6 (j JSON(a Enum8('new' = 1, 'shipped' = 2))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t6 VALUES ('{"a":"shipped"}');
SET enable_json_lazy_type_hints = 0;
ALTER TABLE t6 MODIFY COLUMN j JSON(a Enum8('new' = 9, 'shipped' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
SET enable_json_lazy_type_hints = 1;
ALTER TABLE t6 MODIFY COLUMN j JSON(a Enum8('new' = 9, 'shipped' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t6 MODIFY COLUMN j JSON(a Enum8('new' = 1, 'shipped' = 2, 'lost' = 3), b UInt8) SETTINGS mutations_sync = 2;
SELECT '6', j.a FROM t6;

-- Memory, two type changes of one column in one ALTER
CREATE TABLE t7 (e Enum8('new' = 1, 'shipped' = 2)) ENGINE = Memory;
INSERT INTO t7 VALUES ('shipped');
ALTER TABLE t7 MODIFY COLUMN e String, MODIFY COLUMN e Enum8('new' = 9, 'shipped' = 2); -- { serverError CANNOT_CONVERT_TYPE }
SELECT '7', type FROM system.columns WHERE database = currentDatabase() AND table = 't7' AND name = 'e';
SELECT '7', e FROM t7;

DROP TABLE orders;
DROP TABLE t2;
DROP TABLE t3;
DROP TABLE t4;
DROP TABLE t5;
DROP TABLE t5b;
DROP TABLE t6;
DROP TABLE t7;
