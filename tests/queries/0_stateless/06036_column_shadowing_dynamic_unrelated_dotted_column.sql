-- A `Dynamic` column `a` resolves only the subcolumns whose first component is a type name followed by a subcolumn of
-- that type (`a.UInt64`, `a.Int64.null`, `a.Array(UInt64).size0`), so a column `a.other` or `a.UInt64.other` next to it
-- shadows nothing and may be added or dropped freely, while `a.UInt64` may not newly appear.

DROP TABLE IF EXISTS t_dynamic_dotted;
CREATE TABLE t_dynamic_dotted (id UInt64, a Dynamic)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_dynamic_dotted VALUES (1, 22);

ALTER TABLE t_dynamic_dotted ADD COLUMN `a.other` UInt64 DEFAULT 7;
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.other2.x` UInt64 DEFAULT 8;
SELECT id, a, `a.other`, `a.other2.x` FROM t_dynamic_dotted;
ALTER TABLE t_dynamic_dotted DROP COLUMN `a.other`;
SELECT id, a, `a.other2.x` FROM t_dynamic_dotted;

ALTER TABLE t_dynamic_dotted ADD COLUMN `a.UInt64` UInt64 DEFAULT 9; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.Int64.null` UInt8 DEFAULT 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.Array(UInt64).size0` UInt64 DEFAULT 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.Tuple(x Tuple(y UInt64)).x` UInt64 DEFAULT 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.UInt64.other` UInt64 DEFAULT 10;
ALTER TABLE t_dynamic_dotted ADD COLUMN `a.Array(UInt64).other` UInt64 DEFAULT 11;
SELECT id, a, `a.UInt64.other`, `a.Array(UInt64).other` FROM t_dynamic_dotted;
ALTER TABLE t_dynamic_dotted DROP COLUMN `a.UInt64.other`;
ALTER TABLE t_dynamic_dotted DROP COLUMN `a.Array(UInt64).other`;
SELECT id, a, a.Int64 FROM t_dynamic_dotted;
DROP TABLE t_dynamic_dotted;

-- Both columns declared at creation: dropping the unrelated one is allowed.
CREATE TABLE t_dynamic_dotted (id UInt64, a Dynamic, `a.other` UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO t_dynamic_dotted VALUES (1, 22, 3);
ALTER TABLE t_dynamic_dotted DROP COLUMN `a.other`;
SELECT id, a FROM t_dynamic_dotted;
DROP TABLE t_dynamic_dotted;
