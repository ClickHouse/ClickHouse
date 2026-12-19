-- A column with a dotted name next to a column whose type has dynamic subcolumns only under another path
-- (`a.m.key_...` of a `Map` element `m` of a `Tuple` column `a`) does not shadow anything, so it can be added and dropped.

DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_tuple_both;
DROP TABLE IF EXISTS t_array;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_nullable;
DROP TABLE IF EXISTS t_nullable_both;
DROP TABLE IF EXISTS t_array_nullable;

CREATE TABLE t_tuple (id UInt64, a Tuple(m Map(String, UInt64))) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_tuple VALUES (1, tuple(map('x', 2)));
ALTER TABLE t_tuple ADD COLUMN `a.other` UInt64 DEFAULT 7;
SELECT id, a, `a.other`, `a.m.key_x` FROM t_tuple;
ALTER TABLE t_tuple DROP COLUMN `a.other`;
-- A key of the `Map` element is still a subcolumn of `a`.
ALTER TABLE t_tuple ADD COLUMN `a.m.key_y` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_tuple_both (id UInt64, a Tuple(m Map(String, UInt64)), `a.other` UInt64) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_tuple_both VALUES (1, tuple(map('x', 2)), 3);
ALTER TABLE t_tuple_both DROP COLUMN `a.other`;
SELECT * FROM t_tuple_both;

CREATE TABLE t_array (id UInt64, a Array(Map(String, UInt64))) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_array VALUES (1, [map('x', 2)]);
ALTER TABLE t_array ADD COLUMN `a.other` UInt64 DEFAULT 7;
SELECT * FROM t_array;
ALTER TABLE t_array ADD COLUMN `a.key_y` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A `JSON` element resolves any name under it, but not a name next to it.
CREATE TABLE t_json (id UInt64, a Tuple(j JSON)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_json ADD COLUMN `a.j.x` UInt64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_json ADD COLUMN `a.k` UInt64;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_json' ORDER BY position;

-- `Nullable` and `Array` around the `Tuple` resolve the same names as the `Tuple` itself.
CREATE TABLE t_nullable (id UInt64, a Nullable(Tuple(m Map(String, UInt64)))) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_nullable VALUES (1, tuple(map('x', 2)));
ALTER TABLE t_nullable ADD COLUMN `a.other` UInt64 DEFAULT 7;
SELECT id, a, `a.other` FROM t_nullable;
ALTER TABLE t_nullable DROP COLUMN `a.other`;
ALTER TABLE t_nullable ADD COLUMN `a.m.key_y` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_nullable_both (id UInt64, a Nullable(Tuple(m Map(String, UInt64))), `a.other` UInt64) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_nullable_both VALUES (1, tuple(map('x', 2)), 3);
ALTER TABLE t_nullable_both DROP COLUMN `a.other`;
SELECT * FROM t_nullable_both;

CREATE TABLE t_array_nullable (id UInt64, a Array(Nullable(Tuple(m Map(String, UInt64))))) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_array_nullable VALUES (1, [tuple(map('x', 2))]);
ALTER TABLE t_array_nullable ADD COLUMN `a.other` UInt64 DEFAULT 7;
SELECT * FROM t_array_nullable;
ALTER TABLE t_array_nullable ADD COLUMN `a.m.key_y` UInt64 DEFAULT 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP TABLE t_tuple;
DROP TABLE t_tuple_both;
DROP TABLE t_array;
DROP TABLE t_json;
DROP TABLE t_nullable;
DROP TABLE t_nullable_both;
DROP TABLE t_array_nullable;
