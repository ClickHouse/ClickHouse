-- The quoted `source.a` in a default expression is the subcolumn of the column `source`, regardless of a local alias
-- `source` in the same expression. Rewriting the reference as `getSubcolumn(source, 'a')` must not let that alias
-- capture the column.

DROP TABLE IF EXISTS t_outer_alias_named_like_owner;

CREATE TABLE t_outer_alias_named_like_owner
(
    id UInt8,
    source Tuple(a UInt8),
    d UInt8 DEFAULT tupleElement((CAST(tuple(7), 'Tuple(a UInt8)') AS source), 1) + `source.a`
) ENGINE = Memory;

INSERT INTO t_outer_alias_named_like_owner (id) VALUES (1);
INSERT INTO t_outer_alias_named_like_owner (id, source) VALUES (2, tuple(0));
INSERT INTO t_outer_alias_named_like_owner (id, source) VALUES (3, tuple(5));
SELECT id, source, d FROM t_outer_alias_named_like_owner ORDER BY id;

DROP TABLE t_outer_alias_named_like_owner;

-- The same when the owner has its own default and is calculated as well.
CREATE TABLE t_outer_alias_named_like_owner
(
    id UInt8,
    source Tuple(a UInt8) DEFAULT tuple(3),
    d UInt8 DEFAULT tupleElement((CAST(tuple(7), 'Tuple(a UInt8)') AS source), 1) + `source.a`
) ENGINE = Memory;

INSERT INTO t_outer_alias_named_like_owner (id) VALUES (1);
INSERT INTO t_outer_alias_named_like_owner (id, source) VALUES (2, tuple(5));
SELECT id, source, d FROM t_outer_alias_named_like_owner ORDER BY id;

DROP TABLE t_outer_alias_named_like_owner;
