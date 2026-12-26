-- Tuple subfield pruning must also detect all-default subfields of a constant `Tuple`
-- expression, which reaches the writer as a `ColumnConst`.

DROP TABLE IF EXISTS t_tsp_const;

CREATE TABLE t_tsp_const (id UInt64, x Tuple(a UInt64, b UInt64), y Tuple(a UInt64, n Tuple(p UInt64, q UInt64)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_tsp_const
SELECT number, CAST((1, 0), 'Tuple(a UInt64, b UInt64)'), CAST((2, (3, 0)), 'Tuple(a UInt64, n Tuple(p UInt64, q UInt64))')
FROM numbers(10);

SELECT column, type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_tsp_const' AND active AND column IN ('x', 'y')
ORDER BY column;

SELECT x, y, x.b, y.n.q FROM t_tsp_const ORDER BY id LIMIT 2;

DROP TABLE t_tsp_const;
