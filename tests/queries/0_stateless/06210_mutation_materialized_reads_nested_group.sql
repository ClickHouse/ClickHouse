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
