-- Negative fractional typed `DateTime64` leaves in `(-1, 0)` seconds (e.g. `-0.001`) must not be
-- serialized as a quoted negative-zero Unix timestamp (`"-0.001"`): shards predating PR #135130
-- drop the minus sign in `readDateTimeTextImpl` when the whole-seconds part is zero and silently
-- parse `"-0.001"` as `+0.001`.
--
-- Explicit-timezone leaves use unambiguous local date-time text (`"1969-12-31 23:59:59.999"`),
-- and implicit-timezone (or DST-transition) leaves in `(-1, 0)` use a bare JSON number (`-0.001`).
-- Both forms are parsed identically on old and new shards, under all `date_time_input_format`
-- modes, and under `compatibility = '26.7'`.

SET enable_analyzer = 1;
SET prefer_localhost_replica = 0;
SET serialize_query_plan = 0;
SET date_time_input_format = 'basic';

SELECT 'explicit UTC -0.001 does not emit quoted -0.001';
SELECT count() > 0, countIf(explain LIKE '%"-0.%')
FROM (
    EXPLAIN QUERY TREE dump_ast = 1
    SELECT materialize(CAST('{"a":"1969-12-31 23:59:59.999"}', 'JSON(a DateTime64(3, \'UTC\'))')) AS json
)
WHERE explain LIKE '%1969-12-31 23:59:59.999%';

SELECT 'explicit UTC -0.001 remote, basic';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a":"1969-12-31 23:59:59.999"}', 'JSON(a DateTime64(3, \'UTC\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v;

SELECT 'explicit UTC -0.001 remote, basic, compatibility 26.7';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a":"1969-12-31 23:59:59.999"}', 'JSON(a DateTime64(3, \'UTC\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS compatibility = '26.7';

SELECT 'explicit UTC -0.000000001 remote, basic';
SELECT toUnixTimestamp64Nano(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a":"1969-12-31 23:59:59.999999999"}', 'JSON(a DateTime64(9, \'UTC\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v;

SELECT 'explicit Europe/Berlin -0.001 remote, basic';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a":"1970-01-01 00:59:59.999"}', 'JSON(a DateTime64(3, \'Europe/Berlin\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v;

SELECT 'implicit zone -0.001 emits bare number, not quoted -0.001';
SELECT countIf(explain LIKE '%-0.001%') > 0, countIf(explain LIKE '%"-0.%')
FROM (
    EXPLAIN QUERY TREE dump_ast = 1
    SELECT materialize(CAST('{"a": -0.001}', 'JSON(a DateTime64(3))')) AS json
);

SELECT 'implicit zone -0.001 remote, basic';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -0.001}', 'JSON(a DateTime64(3))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v;

SELECT 'implicit zone -0.001 remote, basic, compatibility 26.7, Asia/Kolkata';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -0.001}', 'JSON(a DateTime64(3))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS compatibility = '26.7', session_timezone = 'Asia/Kolkata';

SELECT 'implicit zone -0.000000001 and -0.123456789 remote, basic and best_effort';
SELECT toUnixTimestamp64Nano(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -0.000000001}', 'JSON(a DateTime64(9))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS compatibility = '26.7';

SELECT toUnixTimestamp64Nano(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -0.123456789}', 'JSON(a DateTime64(9))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS date_time_input_format = 'best_effort', compatibility = '26.7';

-- Pre-1970 DST overlap in an explicit time zone must NOT use ambiguous local wall-clock text:
-- both sides of 1969-10-26 01:30:00 in America/New_York must preserve their distinct UTC instants.
SELECT 'pre-1970 DST overlap America/New_York, basic and best_effort';
SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -5769000.000}', 'JSON(a DateTime64(3, \'America/New_York\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS date_time_input_format = 'basic';

SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -5765400.000}', 'JSON(a DateTime64(3, \'America/New_York\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS date_time_input_format = 'basic';

SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -5769000.000}', 'JSON(a DateTime64(3, \'America/New_York\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS date_time_input_format = 'best_effort';

SELECT toUnixTimestamp64Milli(json.a) AS v
FROM (
    SELECT materialize(CAST('{"a": -5765400.000}', 'JSON(a DateTime64(3, \'America/New_York\'))')) AS json
    FROM remote('127.0.0.1', system.one)
)
ORDER BY v
SETTINGS date_time_input_format = 'best_effort';
