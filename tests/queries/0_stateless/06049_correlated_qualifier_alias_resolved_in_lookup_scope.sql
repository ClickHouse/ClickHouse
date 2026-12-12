-- With `analyzer_alias_hides_table_name`, the type of an outer expression alias decides whether it hides the name of an
-- aliased table expression from a qualifier. The alias must be typed as the lookup resolves it: in the scope where the
-- lookup started, and with the same built query-stable functions as the rest of the query.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

-- `x` of the outer alias `t` is supplied by the scope where the lookup of `t.val` starts, not by the query of `t AS c`.
-- `t.val` reads the outer alias, so every row of `c` counts.
WITH CAST(tuple(x), 'Tuple(val UInt64)') AS t
SELECT (
    SELECT count() FROM t AS c
    WHERE EXISTS (
        WITH 15 AS x
        SELECT 1 WHERE t.val < 20
    )
);

-- The same with a control alias that does not clash with the table name.
WITH CAST(tuple(x), 'Tuple(val UInt64)') AS a
SELECT (
    SELECT count() FROM t AS c
    WHERE EXISTS (
        WITH 15 AS x
        SELECT 1 WHERE a.val < 20
    )
);

-- The same with `x` supplied by a lambda argument.
WITH CAST(tuple(x), 'Tuple(val UInt64)') AS t
SELECT (
    SELECT count() FROM t AS c
    WHERE arrayExists(x -> t.val < 20, [15])
);

-- The type of the alias depends on `randConstant`, which has one value in the whole query. If the alias provides `val`,
-- `t.val` reads it (10), so two rows of `c` count; otherwise, `t.val` is `c.val` and none do. Repeated, because each
-- query draws its own value.
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(tupleNames(t) = ['val'], 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(tupleNames(t) = ['val'], 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(tupleNames(t) = ['val'], 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(tupleNames(t) = ['val'], 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT if(tupleNames(t) = ['val'], 2, 0) = (SELECT count() FROM t AS c WHERE c.val > t.val);

WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(tupleNames(t) = ['val'], 2, 0);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(tupleNames(t) = ['val'], 2, 0);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(tupleNames(t) = ['val'], 2, 0);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(tupleNames(t) = ['val'], 2, 0);
WITH CAST(tuple(10), if(randConstant() % 2, 'Tuple(val UInt64)', 'Tuple(other UInt64)')) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) = if(tupleNames(t) = ['val'], 2, 0);

DROP TABLE t;
