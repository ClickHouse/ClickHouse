-- An abbreviation (`PST`) and an offset from UTC (`+03:00`) are aliases of a time zone: the zone is
-- loaded, shown and stored under its canonical name, `Fixed/UTC±HH:MM:SS` or `UTC`. So every
-- spelling of one zone is one and the same zone, with one name.
-- https://github.com/ClickHouse/pg_clickhouse/issues/582

-- The name of the data type is the canonical one.
SELECT toTypeName(toDateTime(0, 'PST')), toTypeName(toDateTime64(0, 3, '+05:30')), toTypeName(CAST(0 AS DateTime('Z'))),
       toTypeName(toTimeZone(toDateTime(0, 'UTC'), 'UTC+3')), toTypeName(CAST(0 AS Nullable(DateTime64(6, 'GMT-0930'))));

-- Different spellings of one zone give one type.
SELECT toTypeName([toDateTime(0, 'PST'), toDateTime(0, '-08:00'), toDateTime(0, 'UTC-8'), toDateTime(0, 'AKDT'), toDateTime(0, 'Fixed/UTC-08:00:00')]);
SELECT toDateTime('2024-01-15 10:30:45', 'PST') = toDateTime('2024-01-15 10:30:45', '-0800'), toDateTime('2024-01-15 10:30:45', 'PST') = toDateTime('2024-01-15 18:30:45', 'Z');

-- A table keeps the canonical names, so a server of a version that does not know the aliases can
-- read its definition.
DROP TABLE IF EXISTS time_zone_aliases;
CREATE TABLE time_zone_aliases
(
    k UInt8,
    a DateTime('PST'),
    b DateTime64(3, '+05:30'),
    c Nullable(DateTime('UTC+3')),
    d DateTime('Z'),
    e Array(DateTime('CEST'))
)
ENGINE = MergeTree ORDER BY k;

SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'time_zone_aliases' AND name != 'k' ORDER BY position;
SELECT countSubstrings(create_table_query, 'Fixed/UTC'), position(create_table_query, 'PST'), position(create_table_query, '+05:30\'')
FROM system.tables WHERE database = currentDatabase() AND name = 'time_zone_aliases';

INSERT INTO time_zone_aliases VALUES (1, '2024-01-15 10:30:45', '2024-01-15 10:30:45.123', '2024-01-15 10:30:45', '2024-01-15 10:30:45', ['2024-07-15 10:30:45']);
SELECT * EXCEPT k, toUnixTimestamp(a), toUnixTimestamp(b), toUnixTimestamp(c), toUnixTimestamp(d), toUnixTimestamp(e[1]) FROM time_zone_aliases;

ALTER TABLE time_zone_aliases MODIFY COLUMN a DateTime('PDT');
SELECT a, toTypeName(a) FROM time_zone_aliases WHERE a = toDateTime('2024-01-15 18:30:45', 'UTC');

DROP TABLE time_zone_aliases;

-- The setting keeps the canonical name too. Its text travels to the client, to the other servers of a
-- distributed query and into the commands of a mutation, where a peer of an older version reads it.
SET session_timezone = 'PST';
SELECT timeZone(), getSetting('session_timezone'), toString(toDateTime(0)), toTypeName(toDateTime(0));
SELECT value FROM system.settings WHERE name = 'session_timezone';

SET session_timezone = '+05:45';
SELECT timeZone(), getSetting('session_timezone'), toString(toDateTime(0));

SET session_timezone = 'UTC-3:30';
SELECT timeZone(), getSetting('session_timezone'), toString(toDateTime(0));

SET session_timezone = 'UT';
SELECT timeZone(), getSetting('session_timezone');

SET TIME ZONE 'NZDT';
SELECT timeZone(), getSetting('session_timezone');

SET TIME ZONE '-00:00';
SELECT timeZone(), getSetting('session_timezone');

SELECT timeZone(), getSetting('session_timezone'), toString(toDateTime(0)) SETTINGS session_timezone = 'JST';

-- A canonical name and an empty value are kept as they are.
SET session_timezone = 'Fixed/UTC+01:15:00';
SELECT timeZone(), getSetting('session_timezone');
SET session_timezone = 'Europe/Amsterdam';
SELECT timeZone(), getSetting('session_timezone');
SET session_timezone = '';
SELECT getSetting('session_timezone');

-- The zones of the remote servers are the ones that the initiator means.
SELECT DISTINCT timeZone(), toString(toDateTime(0)) FROM remote('127.0.0.{1,2}', system.one) SETTINGS session_timezone = 'HKT';
