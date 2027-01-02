-- A MATERIALIZED expression that reads a flattened `Nested` group as a whole failed every ALTER UPDATE with UNKNOWN_IDENTIFIER.
-- It depends on the arrays of the group, so an update of one of them recalculates it.

DROP TABLE IF EXISTS t_06210;
CREATE TABLE t_06210
(
    id UInt64,
    n Nested(x UInt64, y UInt64),
    v UInt64,
    k UInt64 MATERIALIZED arraySum(tupleElement(n, 'x'))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_06210 (id, n.x, n.y, v) VALUES (1, [10], [20], 1);
ALTER TABLE t_06210 UPDATE v = 2 WHERE 1 SETTINGS mutations_sync = 2;
SELECT v, k FROM t_06210;
ALTER TABLE t_06210 UPDATE `n.x` = [5] WHERE 1 SETTINGS mutations_sync = 2;
SELECT v, k FROM t_06210;

DROP TABLE t_06210;

-- A MATERIALIZED member of the group reading the group itself is not supported: the group would be built with its old value.
CREATE TABLE t_06210_member
(
    id UInt64,
    `n.x` Array(UInt64),
    `n.y` Array(UInt64) MATERIALIZED arrayMap(x -> x + 1, tupleElement(n, 'x')),
    `n.z` Array(UInt64) MATERIALIZED arrayMap(x -> x + 2, tupleElement(n, 'x'))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_06210_member (id, `n.x`) VALUES (1, [10]);
ALTER TABLE t_06210_member UPDATE `n.x` = [7, 8] WHERE 1 SETTINGS mutations_sync = 2; -- { serverError UNKNOWN_IDENTIFIER }
SELECT `n.x`, `n.y`, `n.z` FROM t_06210_member;

DROP TABLE t_06210_member;

-- A scalar MATERIALIZED column with the prefix of the group is not a member of it.
CREATE TABLE t_06210_scalar
(
    id UInt64,
    n Nested(x UInt64, y UInt64),
    v UInt64,
    `n.sum` UInt64 MATERIALIZED arraySum(tupleElement(n, 'x'))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_06210_scalar (id, `n.x`, `n.y`, v) VALUES (1, [10], [20], 1);
ALTER TABLE t_06210_scalar UPDATE v = 2 WHERE 1 SETTINGS mutations_sync = 2;
SELECT v, `n.sum` FROM t_06210_scalar;

DROP TABLE t_06210_scalar;
