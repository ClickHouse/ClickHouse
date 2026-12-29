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

-- The type names match, but the columns keep the implicit time zone they were created with.
SET session_timezone = 'Europe/Berlin';
CREATE TEMPORARY TABLE implicit_timezone (ts DateTime, ts64 DateTime64(3), arr Array(DateTime)) ENGINE = Memory;
INSERT INTO implicit_timezone SELECT toDateTime('2020-01-01 00:00:00') AS ts, ts, [ts];
SET session_timezone = 'Asia/Tokyo';

SELECT
    number,
    toUnixTimestamp(if(number = 0, ts, if(number = 1, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00')))),
    toUnixTimestamp(if(number = 0, arr, if(number = 1, [toDate('2020-01-01')], [toDateTime('2020-01-01 00:00:00')]))[1]),
    dynamicType(if(number = 0, 1::Dynamic, if(number = 1, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00'))))
FROM implicit_timezone CROSS JOIN numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 1;

SELECT
    number,
    toUnixTimestamp(if(number = 0, ts, if(number = 1, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00')))),
    toUnixTimestamp(if(number = 0, arr, if(number = 1, [toDate('2020-01-01')], [toDateTime('2020-01-01 00:00:00')]))[1]),
    dynamicType(if(number = 0, 1::Dynamic, if(number = 1, toDate('2020-01-01'), toDateTime('2020-01-01 00:00:00'))))
FROM implicit_timezone CROSS JOIN numbers(3)
ORDER BY number
SETTINGS optimize_if_chain_to_multiif = 0;

-- The chain is rewritten only when every `if` has the same type and time zone.
SET optimize_if_chain_to_multiif = 1;

SELECT countIf(explain LIKE '%function_name: multiIf%') FROM
(
    EXPLAIN QUERY TREE SELECT if(number = 0, ts64, if(number = 1, toDate('2020-01-01'), toDateTime64('2020-01-01 00:00:00', 3)))
    FROM implicit_timezone CROSS JOIN numbers(3)
);

SELECT countIf(explain LIKE '%function_name: multiIf%') FROM
(
    EXPLAIN QUERY TREE SELECT if(number = 0, toDateTime('2020-01-01 00:00:00'), if(number = 1, toDate('2020-01-01'), toDateTime('2020-01-02 00:00:00')))
    FROM numbers(3)
);
