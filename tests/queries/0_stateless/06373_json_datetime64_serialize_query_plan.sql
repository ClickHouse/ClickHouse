-- Tags: shard

-- When `serialize_query_plan = 1`, `ReadFromTableFunctionStep` ships only the serialized AST
-- and modifiers of the table function, and the receiving shard resolves it in the outer query's
-- context (`QueryPlan::resolveStorages`). Typed `DateTime64` leaves in `JSON` constants inside a
-- nested table function must therefore be encoded for that outer `date_time_input_format`, even
-- when the enclosing subquery overrides `date_time_input_format`.

SET enable_analyzer = 1;
SET prefer_localhost_replica = 0;
SET serialize_query_plan = 1;

SELECT 'outer basic, inner values best_effort, before 1970';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one) AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3, \'UTC\'))',
        CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
    SETTINGS date_time_input_format = 'best_effort'
) AS s
ORDER BY 1
SETTINGS date_time_input_format = 'basic';

SELECT 'outer best_effort, inner values basic, before 1970';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one) AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3, \'UTC\'))',
        CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
    SETTINGS date_time_input_format = 'basic'
) AS s
ORDER BY 1
SETTINGS date_time_input_format = 'best_effort';

SELECT 'outer basic, inner values best_effort, before 1970, compatibility 26.7';
SELECT toUnixTimestamp64Milli(j.a)
FROM remote('127.0.0.1', system.one) AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(3, \'UTC\'))',
        CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
    SETTINGS date_time_input_format = 'best_effort'
) AS s
ORDER BY 1
SETTINGS date_time_input_format = 'basic', compatibility = '26.7';

SELECT 'outer basic, inner values best_effort, after 2286';
SELECT toUnixTimestamp64Micro(j.a)
FROM remote('127.0.0.1', system.one) AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(6, \'UTC\'))',
        CAST('{"a":"2286-11-20 17:46:40.123456"}', 'JSON(a DateTime64(6, \'UTC\'))'))
    SETTINGS date_time_input_format = 'best_effort'
) AS s
ORDER BY 1
SETTINGS date_time_input_format = 'basic';

SELECT 'outer best_effort_us, inner values basic, after 2286';
SELECT toUnixTimestamp64Micro(j.a)
FROM remote('127.0.0.1', system.one) AS r
CROSS JOIN
(
    SELECT j
    FROM values(
        'j JSON(a DateTime64(6, \'UTC\'))',
        CAST('{"a":"2286-11-20 17:46:40.123456"}', 'JSON(a DateTime64(6, \'UTC\'))'))
    SETTINGS date_time_input_format = 'basic'
) AS s
ORDER BY 1
SETTINGS date_time_input_format = 'best_effort_us';

SELECT '3-level nested: outer best_effort, middle remote basic, inner values best_effort';
SELECT v
FROM
(
    SELECT toUnixTimestamp64Milli(j.a) AS v
    FROM remote('127.0.0.1', system.one) AS r
    CROSS JOIN
    (
        SELECT j
        FROM values(
            'j JSON(a DateTime64(3, \'UTC\'))',
            CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
        SETTINGS date_time_input_format = 'best_effort'
    ) AS s
    SETTINGS date_time_input_format = 'basic'
)
ORDER BY 1
SETTINGS date_time_input_format = 'best_effort';

SELECT 'IN subquery set: outer basic, inner values best_effort';
SELECT count()
FROM remote('127.0.0.1', system.one)
WHERE toInt64(dummy) - 2000 IN
(
    SELECT toUnixTimestamp64Milli(j.a)
    FROM values(
        'j JSON(a DateTime64(3, \'UTC\'))',
        CAST('{"a":"1969-12-31 23:59:58.000"}', 'JSON(a DateTime64(3, \'UTC\'))'))
    SETTINGS date_time_input_format = 'best_effort'
)
SETTINGS date_time_input_format = 'basic';
