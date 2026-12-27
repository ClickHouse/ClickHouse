-- Tuple subfield pruning must not drop a `JSON` element whose typed paths are physical zeros:
-- the reconstruction of a missing `JSON` element uses the declared default of an `Enum` hint,
-- which is not the stored zero.

DROP TABLE IF EXISTS t_tsp_json_enum;

CREATE TABLE t_tsp_json_enum
(
    id UInt64,
    x Tuple(a UInt64, j JSON(e Enum8('negative' = -1, 'zero' = 0))),
    y Tuple(a UInt64, n Tuple(p UInt64, j JSON(e Enum8('negative' = -1, 'zero' = 0))))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_tsp_json_enum VALUES (1, (10, '{"e":"zero"}'), (20, (0, '{"e":"zero"}')));

SELECT x.j.e, y.n.j.e FROM t_tsp_json_enum;

OPTIMIZE TABLE t_tsp_json_enum FINAL;

SELECT x.j.e, y.n.j.e FROM t_tsp_json_enum;

DROP TABLE t_tsp_json_enum;
