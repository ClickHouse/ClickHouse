SET join_use_nulls = 0;

-- A table of the `Join` engine that lists a key twice takes one argument for it.
DROP TABLE IF EXISTS t_join_repeated_key;
CREATE TABLE t_join_repeated_key (a UInt32, b UInt16, v String) ENGINE = Join(ANY, LEFT, a, a, b);
INSERT INTO t_join_repeated_key VALUES (1, 7, 'good');

SELECT joinGet('t_join_repeated_key', 'v', toUInt32(1), toUInt16(7)), joinGet('t_join_repeated_key', 'v', toUInt32(1), toUInt16(8));
SELECT joinGetOrNull('t_join_repeated_key', 'v', toUInt32(1), toUInt16(7)), joinGetOrNull('t_join_repeated_key', 'v', toUInt32(1), toUInt16(8));

-- The join checks each of the two equalities on this key.
SELECT l.x, l.y, l.z, r.v
FROM (SELECT toUInt32(1) AS x, toUInt32(number + 1) AS y, toUInt16(7) AS z FROM numbers(2)) AS l
LEFT ANY JOIN t_join_repeated_key AS r ON l.x = r.a AND l.y = r.a AND l.z = r.b
ORDER BY l.y;

DROP TABLE t_join_repeated_key;

-- The inequality of an `ASOF` join reads a right column that an equality reads too.
SELECT l.a, r.k, r.b
FROM (SELECT number AS a, number + 1 AS b, number + 2 AS t FROM numbers(2)) AS l
ASOF LEFT JOIN (SELECT number AS k, number + 1 AS b FROM numbers(2)) AS r
ON l.a = r.k AND l.b = r.b AND l.t >= r.k
ORDER BY l.a
SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

-- A key of `USING` that needs a conversion is not a key of a table of the `Join` engine. Only a native integer key works.
DROP TABLE IF EXISTS t_join_converted_key;
CREATE TABLE t_join_converted_key (x Float32, v String) ENGINE = Join(ALL, FULL, x) SETTINGS join_use_nulls = 1;

SELECT r.x
FROM (SELECT toFloat64(number) AS x FROM numbers(2)) AS l
FULL JOIN t_join_converted_key AS r USING (x)
SETTINGS join_use_nulls = 1; -- { serverError INCOMPATIBLE_TYPE_OF_JOIN }

DROP TABLE t_join_converted_key;
