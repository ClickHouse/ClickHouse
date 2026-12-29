-- https://github.com/ClickHouse/ClickHouse/issues/146173

SET enable_analyzer = 1;
SET session_timezone = 'UTC';

SELECT id, toTypeName(s), toString(s) FROM
(
    SELECT id, if(id = 1, toDateTime64('2020-01-01 00:00:00', 3, 'Europe/Berlin'), if(id = 2, toTime64('12:00:00', 6), toDateTime64('2020-01-01 00:00:00', 1, 'Asia/Tokyo'))) AS s
    FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT id, toTypeName(s), toString(s) FROM
(
    SELECT id, if(id = 1, toDateTime64('2020-01-01 00:00:00', 3, 'Europe/Berlin'), if(id = 2, toTime64('12:00:00', 6), toDateTime64('2020-01-01 00:00:00', 1, 'Asia/Tokyo'))) AS s
    FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 0;

-- The final types match, only the inner `if` has another time zone.
SELECT id, toString(if(id = 1, toDateTime('2020-01-01 00:00:00', 'Europe/Berlin'), if(id = 2, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'))))
FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT id, toString(if(id = 1, toDateTime('2020-01-01 00:00:00', 'Europe/Berlin'), if(id = 2, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'))))
FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 0;

SELECT id, toString(if(id = 1, [tuple(toDateTime64('2020-01-01 00:00:00', 6, 'Europe/Berlin'))], if(id = 2, [tuple(toDate('2020-01-01'))], [tuple(toDateTime64('2020-01-01 00:00:00', 3, 'Asia/Tokyo'))])))
FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT id, toString(if(id = 1, [tuple(toDateTime64('2020-01-01 00:00:00', 6, 'Europe/Berlin'))], if(id = 2, [tuple(toDate('2020-01-01'))], [tuple(toDateTime64('2020-01-01 00:00:00', 3, 'Asia/Tokyo'))])))
FROM (SELECT arrayJoin([1, 2, 3])::UInt8 AS id)
ORDER BY id
SETTINGS optimize_if_chain_to_multiif = 0;
