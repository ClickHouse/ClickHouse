-- The defaults of the supplied columns are not calculated, so their aliases are not in the scope of the calculated
-- defaults: a callable alias `getSubcolumn` there does not prevent reading a subcolumn of a calculated column.

DROP TABLE IF EXISTS t;
CREATE TABLE t
(
    a UInt8 DEFAULT arraySum(arrayMap((x -> x) AS getSubcolumn, [1])),
    b UInt8 DEFAULT getSubcolumn(1),
    `source.x` Tuple(y UInt8) DEFAULT tuple(7),
    d UInt8 DEFAULT `source.x.y`
) ENGINE = Memory;

INSERT INTO t (a, b) VALUES (1, 1);
INSERT INTO t (a, b, `source.x`) VALUES (2, 2, tuple(8));
SELECT * FROM t ORDER BY a;

DROP TABLE t;
