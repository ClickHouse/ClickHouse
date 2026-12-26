-- An outer expression alias that the lookup cannot reach - because a query boundary with
-- `enable_global_with_statement = 0` lies between it and the scope where the lookup started -
-- gives the qualifier no second reading, so the table name of an intermediate query stays visible.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

-- The alias `t` is not visible from the innermost subquery: `t.val` reads `t AS c`.
WITH CAST(tuple(10), 'Tuple(val UInt64)') AS t
SELECT (
    SELECT count() FROM t AS c
    WHERE EXISTS (
        SELECT 1 WHERE t.val > 15
        SETTINGS enable_global_with_statement = 0
    )
);

-- The same with a different alias name.
WITH CAST(tuple(10), 'Tuple(val UInt64)') AS x
SELECT (
    SELECT count() FROM t AS c
    WHERE EXISTS (
        SELECT 1 WHERE t.val > 15
        SETTINGS enable_global_with_statement = 0
    )
);

-- With the alias visible, it is the reading of `t.val`: 10 > 15 is false.
WITH CAST(tuple(10), 'Tuple(val UInt64)') AS t
SELECT (
    SELECT count() FROM t AS c
    WHERE EXISTS (
        SELECT 1 WHERE t.val > 15
    )
);

DROP TABLE t;
