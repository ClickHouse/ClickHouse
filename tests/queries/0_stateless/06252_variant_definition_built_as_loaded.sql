-- A table loads its keys, skip indices and projections with the strict default of `variant_throw_on_type_mismatch`,
-- so a definition that builds only with the setting disabled is refused when it is created or altered.

SET variant_throw_on_type_mismatch = 0;

CREATE TABLE t_index (c Variant(UInt64, Array(UInt64)), INDEX i lower(c) TYPE minmax) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_projection (c Variant(UInt64, Array(UInt64)), PROJECTION p (SELECT lower(c) AS h GROUP BY h)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_key (c Variant(UInt64, Array(UInt64))) ENGINE = MergeTree ORDER BY lower(c) SETTINGS allow_nullable_key = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

CREATE TABLE t_alter (c Variant(UInt64, Array(UInt64)), s String, INDEX j lower(s) TYPE minmax) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_alter ADD INDEX i lower(c) TYPE minmax; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_alter ADD PROJECTION p (SELECT lower(c) AS h GROUP BY h); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_alter MODIFY COLUMN s Variant(UInt64, Array(UInt64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_alter ADD COLUMN x UInt8;

-- A definition that one type of the Variant fits is accepted as before and loads with the default.
CREATE TABLE t_fits (c Variant(UInt64, String), INDEX i lower(c) TYPE minmax, PROJECTION p (SELECT lower(c) AS h GROUP BY h)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fits VALUES (1), ('A');

SET variant_throw_on_type_mismatch = 1;
DETACH TABLE t_alter;
ATTACH TABLE t_alter;
DETACH TABLE t_fits;
ATTACH TABLE t_fits;
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
SELECT count() FROM t_fits;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_alter' ORDER BY name;

DROP TABLE t_alter;
DROP TABLE t_fits;
