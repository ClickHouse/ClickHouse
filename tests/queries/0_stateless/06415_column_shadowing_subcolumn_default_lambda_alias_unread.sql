-- A `DEFAULT` expression that reads a subcolumn of an alias in the body of a lambda does not read the column
-- with the same name, so the default of that column is not calculated.

DROP TABLE IF EXISTS t_shadow_lambda_alias_unread;
CREATE TABLE t_shadow_lambda_alias_unread (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shadow_lambda_alias_unread VALUES (0), (1);

ALTER TABLE t_shadow_lambda_alias_unread ADD COLUMN x Tuple(a UInt32) DEFAULT tuple(intDiv(100, id));
ALTER TABLE t_shadow_lambda_alias_unread ADD COLUMN z Array(UInt32)
    DEFAULT arrayMap(v -> tuple(CAST(tuple(1), 'Tuple(a UInt32)') AS x, x.a + 1).2, [1]);
-- The alias in the outer lambda is visible in a nested one.
ALTER TABLE t_shadow_lambda_alias_unread ADD COLUMN y Array(UInt32)
    DEFAULT arrayMap(v -> tuple(CAST(tuple(1), 'Tuple(a UInt32)') AS x, arraySum(arrayMap(u -> x.a + 2, [1]))).2, [1]);

SELECT id, z, y FROM t_shadow_lambda_alias_unread ORDER BY id;

DROP TABLE t_shadow_lambda_alias_unread;
