-- A column `a.size0` that the `INSERT` supplies keeps its value in the `DEFAULT` and `MATERIALIZED` expressions
-- that read it, also when the `Array` column `a` is omitted and filled with empty arrays.

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, a Array(UInt64), `a.size0` UInt64, d UInt64 DEFAULT `a.size0` + 1, e UInt64 MATERIALIZED `a.size0` * 2)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t (id, `a.size0`) VALUES (1, 44);
INSERT INTO t (id, `a.size0`) SELECT 2, 45;
INSERT INTO t (id, `a.size0`) FORMAT JSONEachRow {"id": 3, "a.size0": 46}

SELECT *, e FROM t ORDER BY id;

DROP TABLE t;
