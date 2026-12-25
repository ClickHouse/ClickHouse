-- Tags: no-replicated-database
-- no-replicated-database: a Replicated database does not allow ALTER commands of different types in one query.

-- A mutation that follows a column change in the same ALTER reads its DateTime
-- literals against the changed column, not against the one before the statement.
--
-- Rows: id 1 holds the instant '2000-01-01 01:00:00' denotes in the session
-- timezone, id 9 the one it denotes in UTC, id 5 the one in the server timezone.

SET session_timezone = 'America/Denver';
SET mutations_sync = 2;

-- To a type with an explicit timezone: the literal is read in that timezone.
DROP TABLE IF EXISTS mut_tz_to_utc SYNC;
CREATE TABLE mut_tz_to_utc (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_to_utc VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
ALTER TABLE mut_tz_to_utc MODIFY COLUMN time DateTime('UTC'), DELETE WHERE time IN ('2000-01-01 01:00:00');
SELECT 'to utc survivors', arraySort(groupArray(id)) FROM mut_tz_to_utc;

-- To String: the literal stays a string. The rows it equals depend on the timezone
-- the conversion used, so each flag is compared with the stored string.
DROP TABLE IF EXISTS mut_tz_to_string SYNC;
CREATE TABLE mut_tz_to_string (id UInt32, time DateTime, in_list UInt8, not_in_list UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_to_string (id, time) VALUES (1, toDateTime('2000-01-01 01:00:00')), (5, toDateTime('2000-01-01 01:00:00', serverTimezone())), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
ALTER TABLE mut_tz_to_string MODIFY COLUMN time String,
    UPDATE in_list = 1 WHERE time IN ('2000-01-01 01:00:00'),
    UPDATE not_in_list = 1 WHERE time NOT IN ('2000-01-01 01:00:00');
SELECT 'to string', sum(in_list) > 0, countIf(in_list != (time = '2000-01-01 01:00:00')), countIf(not_in_list = in_list) FROM mut_tz_to_string;

-- A renamed column is found under its new name.
DROP TABLE IF EXISTS mut_tz_renamed SYNC;
CREATE TABLE mut_tz_renamed (id UInt32, time DateTime) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_renamed VALUES (1, toDateTime('2000-01-01 01:00:00')), (9, toDateTime('2000-01-01 01:00:00', 'UTC'));
ALTER TABLE mut_tz_renamed RENAME COLUMN time TO moment, DELETE WHERE moment IN ('2000-01-01 01:00:00');
SELECT 'renamed survivors', arraySort(groupArray(id)) FROM mut_tz_renamed;

-- An added column takes the assigned literal in the session timezone.
DROP TABLE IF EXISTS mut_tz_added SYNC;
CREATE TABLE mut_tz_added (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO mut_tz_added VALUES (1);
ALTER TABLE mut_tz_added ADD COLUMN time DateTime, UPDATE time = '2000-01-01 01:00:00' WHERE 1;
SELECT 'added', toUnixTimestamp(time) FROM mut_tz_added;

DROP TABLE mut_tz_to_utc SYNC;
DROP TABLE mut_tz_to_string SYNC;
DROP TABLE mut_tz_renamed SYNC;
DROP TABLE mut_tz_added SYNC;
