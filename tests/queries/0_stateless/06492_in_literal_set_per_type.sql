-- One literal gives different sets for `Bool` and `UInt8`, and for `DateTime` in two time zones, so they must not share a set.

DROP TABLE IF EXISTS t_in_sets;
CREATE TABLE t_in_sets
(
    b Bool, u UInt8, nb Nullable(Bool), nu Nullable(UInt8), ab Array(Bool), au Array(UInt8), tb Tuple(Bool), tu Tuple(UInt8), mb Map(UInt8, Bool), mu Map(UInt8, UInt8),
    utc DateTime('UTC'), tokyo DateTime('Asia/Tokyo'), utc64 DateTime64(3, 'UTC'), tokyo64 DateTime64(3, 'Asia/Tokyo'), np Nullable(Point)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_in_sets VALUES (true, 2, true, 2, [true], [2], tuple(true), tuple(2), map(1, true), map(1, 2),
    '2020-01-01 00:00:00', '2020-01-01 00:00:00', '2020-01-01 00:00:00', '2020-01-01 00:00:00', (1, 2));

SELECT 'scalar', countIf(b IN (2)), countIf(u IN (2)) FROM t_in_sets;
SELECT 'scalar reversed', countIf(u IN (2)), countIf(b IN (2)) FROM t_in_sets;
SELECT 'nullable', countIf(nb IN (2)), countIf(nu IN (2)) FROM t_in_sets;
SELECT 'array', countIf(ab IN ([2])), countIf(au IN ([2])) FROM t_in_sets;
SELECT 'array reversed', countIf(au IN ([2])), countIf(ab IN ([2])) FROM t_in_sets;
SELECT 'tuple', countIf(tb IN (tuple(2))), countIf(tu IN (tuple(2))) FROM t_in_sets;
SELECT 'two keys', countIf((b, u) IN ((2, 2))), countIf((u, u) IN ((2, 2))) FROM t_in_sets;
SELECT 'map', countIf(mb IN (map(1, 2))), countIf(mu IN (map(1, 2))) FROM t_in_sets;
SELECT 'where', count() FROM t_in_sets WHERE b NOT IN (2, 3) AND u IN (2, 3);
SELECT 'time zone', countIf(utc IN ('2020-01-01 00:00:00')), countIf(tokyo IN ('2020-01-01 00:00:00')) FROM t_in_sets;
SELECT 'time zone 64', countIf(utc64 IN ('2020-01-01 00:00:00')), countIf(tokyo64 IN ('2020-01-01 00:00:00')) FROM t_in_sets;
-- The set of a `Nullable` key of a named type is found by that name.
SELECT 'nullable point', countIf(np IN ((1., 2.), (3., 4.))) FROM t_in_sets;

DROP TABLE t_in_sets;
