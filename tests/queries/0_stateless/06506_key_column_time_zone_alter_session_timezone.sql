-- INSERTs and merges compute a key in the time zone of the server, whatever the `session_timezone` of an `ALTER` is, so the check
-- that a change of the time zone of a column keeps the values of the key must not depend on `session_timezone`.
-- `2026-01-01 00:00:00` in `UTC` is written as a number, because the time zone of the server is random in the tests.

DROP TABLE IF EXISTS t_folded;
DROP TABLE IF EXISTS t_folded_dst;
DROP TABLE IF EXISTS t_implicit;
DROP TABLE IF EXISTS t_implicit_dst;
DROP TABLE IF EXISTS t_aggregate;
DROP TABLE IF EXISTS t_plain;
DROP TABLE IF EXISTS t_created;
DROP TABLE IF EXISTS t_created_dst;

-- The tests run with a random `session_timezone`, and a `DateTime` column keeps the one of its `CREATE` until the server restarts.
SET session_timezone = '';

-- Neither time zone of the column is the one of the session, but the stored key compares with the one of the server.
CREATE TABLE t_folded (id UInt64, dt DateTime) ENGINE = MergeTree PARTITION BY id + (timezoneOf(dt) = timezoneOf(toDateTime(0))) ORDER BY id;
INSERT INTO t_folded VALUES (0, 1767225600);
SET session_timezone = 'America/Los_Angeles';
ALTER TABLE t_folded MODIFY COLUMN dt DateTime('Pacific/Kiritimati'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_folded_dst (id UInt64, dt DateTime('Pacific/Kiritimati')) ENGINE = MergeTree PARTITION BY id + (timezoneOf(dt) = timezoneOf(toDateTime(0))) ORDER BY id;
ALTER TABLE t_folded_dst ATTACH PARTITION 1 FROM t_folded; -- { serverError INCOMPATIBLE_COLUMNS }
SET session_timezone = '';
SELECT 'folded', count() FROM t_folded WHERE id + (timezoneOf(dt) = timezoneOf(toDateTime(0))) = 1;

-- `DateTime` without a time zone has the one of the server in the table, also if the session has the time zone of the column.
CREATE TABLE t_implicit (id UInt64, dt DateTime('Pacific/Kiritimati')) ENGINE = MergeTree PARTITION BY toHour(dt) ORDER BY id;
INSERT INTO t_implicit VALUES (0, 1767225600);
SET session_timezone = 'Pacific/Kiritimati';
ALTER TABLE t_implicit MODIFY COLUMN dt DateTime; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_implicit_dst (id UInt64, dt DateTime) ENGINE = MergeTree PARTITION BY toHour(dt) ORDER BY id;
ALTER TABLE t_implicit_dst ATTACH PARTITION 14 FROM t_implicit; -- { serverError INCOMPATIBLE_COLUMNS }
SET session_timezone = '';
SELECT 'implicit', count() FROM t_implicit WHERE toHour(dt) = 14;

-- The same inside the arguments of an aggregate function.
CREATE TABLE t_aggregate (id UInt64, s AggregateFunction(max, DateTime('Pacific/Kiritimati')))
ENGINE = AggregatingMergeTree PARTITION BY id + length(timezoneOf(finalizeAggregation(s))) ORDER BY id SETTINGS allow_suspicious_indices = 1;
SET session_timezone = 'Pacific/Kiritimati';
ALTER TABLE t_aggregate MODIFY COLUMN s AggregateFunction(max, DateTime); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A key that uses the column as is allows the change with any `session_timezone`.
CREATE TABLE t_plain (dt DateTime) ENGINE = MergeTree PARTITION BY dt ORDER BY dt;
INSERT INTO t_plain VALUES (1767225600);
ALTER TABLE t_plain MODIFY COLUMN dt DateTime('Pacific/Kiritimati');
SELECT 'plain', toUnixTimestamp(dt) FROM t_plain WHERE dt = toDateTime(1767225600);
ALTER TABLE t_plain MODIFY COLUMN dt DateTime;
SELECT 'plain', toUnixTimestamp(dt) FROM t_plain WHERE dt = toDateTime(1767225600);

-- A table created with another `session_timezone` computes the key in that time zone, until it is loaded again.
SET session_timezone = 'Pacific/Kiritimati';
CREATE TABLE t_created (id UInt64, dt DateTime) ENGINE = MergeTree PARTITION BY toHour(dt) ORDER BY id;
INSERT INTO t_created VALUES (0, 1767225600);
SET session_timezone = '';
SELECT 'created', partition_id FROM system.parts WHERE database = currentDatabase() AND table = 't_created' AND active;
ALTER TABLE t_created MODIFY COLUMN dt DateTime('UTC'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_created_dst (id UInt64, dt DateTime('UTC')) ENGINE = MergeTree PARTITION BY toHour(dt) ORDER BY id;
ALTER TABLE t_created_dst ATTACH PARTITION 14 FROM t_created; -- { serverError INCOMPATIBLE_COLUMNS }

-- An `ALTER` of another column, and naming the time zone that the column has, are allowed.
ALTER TABLE t_created ADD COLUMN other UInt8;
ALTER TABLE t_created MODIFY COLUMN dt DateTime('Pacific/Kiritimati');
SELECT 'created', count() FROM t_created WHERE toHour(dt) = 14;

DROP TABLE t_folded;
DROP TABLE t_folded_dst;
DROP TABLE t_implicit;
DROP TABLE t_implicit_dst;
DROP TABLE t_aggregate;
DROP TABLE t_plain;
DROP TABLE t_created;
DROP TABLE t_created_dst;
