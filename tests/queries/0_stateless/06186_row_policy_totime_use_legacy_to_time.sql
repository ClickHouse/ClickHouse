-- A row policy created with `use_legacy_to_time = 1` stores `toTimeWithFixedDate`, so its filter
-- selects the same rows whatever the `use_legacy_to_time` of the reader.

SET enable_time_time64_type = 1;

DROP TABLE IF EXISTS t_rp_totime;
DROP TABLE IF EXISTS t_rp_totime_hour;
DROP TABLE IF EXISTS t_rp_totime_alter;
DROP TABLE IF EXISTS t_rp_totime_default;
DROP TABLE IF EXISTS t_rp_totime_name;
DROP TABLE IF EXISTS t_rp_totime_column;

CREATE TABLE t_rp_totime (id UInt32, dt DateTime('UTC'), secret String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_rp_totime_hour (id UInt32, dt DateTime('UTC'), secret String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_rp_totime_alter (id UInt32, dt DateTime('UTC'), secret String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_rp_totime_default (id UInt32, dt DateTime('UTC'), secret String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_rp_totime_name (id UInt32, dt DateTime('UTC'), secret String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_rp_totime_column (id UInt32, toTime UInt32) ENGINE = MergeTree ORDER BY id;

-- Legacy toUInt32(toTime(dt)): 08:00 -> 115200, 13:00 -> 133200, 15:30 -> 142200; the new toTime: 28800, 46800, 55800.
INSERT INTO t_rp_totime VALUES (1, '2020-01-02 13:00:00', 'AFTERNOON-SENSITIVE'), (2, '2020-01-02 08:00:00', 'morning-public'), (3, '2020-01-02 15:30:00', 'AFTERNOON-SENSITIVE');
INSERT INTO t_rp_totime_hour SELECT * FROM t_rp_totime;
INSERT INTO t_rp_totime_alter SELECT * FROM t_rp_totime;
INSERT INTO t_rp_totime_default SELECT * FROM t_rp_totime;
INSERT INTO t_rp_totime_name SELECT * FROM t_rp_totime;
INSERT INTO t_rp_totime_column VALUES (1, 1), (2, 2);

SET use_legacy_to_time = 1;
CREATE ROW POLICY rp_totime ON t_rp_totime USING toUInt32(toTime(dt)) < 129600 TO ALL;
CREATE ROW POLICY rp_totime_hour ON t_rp_totime_hour USING toHour(toTime(dt)) < 12 TO ALL;
-- `toTime` passed by name to a higher-order function and in a composition.
CREATE ROW POLICY rp_totime_name ON t_rp_totime_name USING toUInt32(arrayMap(toTime, [dt])[1]) < 129600 OR toUInt32(arrayMap(identity | toTime, [dt])[1]) < 129600 TO ALL;
-- A column named `toTime` is not a function.
CREATE ROW POLICY rp_totime_column ON t_rp_totime_column USING toTime = 2 TO ALL;

SELECT 'stored';
SHOW CREATE ROW POLICY rp_totime ON t_rp_totime;
SHOW CREATE ROW POLICY rp_totime_hour ON t_rp_totime_hour;
SHOW CREATE ROW POLICY rp_totime_name ON t_rp_totime_name;
SHOW CREATE ROW POLICY rp_totime_column ON t_rp_totime_column;

SELECT 'legacy reader';
SELECT id, secret FROM t_rp_totime ORDER BY id;
SELECT id FROM t_rp_totime_hour ORDER BY id;

SET use_legacy_to_time = 0;
SELECT 'default reader';
SELECT id, secret FROM t_rp_totime ORDER BY id;
SELECT id FROM t_rp_totime_hour ORDER BY id;
SELECT id FROM t_rp_totime_name ORDER BY id;
SELECT id FROM t_rp_totime_column ORDER BY id;

CREATE ROW POLICY rp_totime_alter ON t_rp_totime_alter USING 1 TO ALL;
SET use_legacy_to_time = 1;
ALTER ROW POLICY rp_totime_alter ON t_rp_totime_alter USING toUInt32(toTime(dt)) < 129600;
SET use_legacy_to_time = 0;
SELECT 'altered';
SHOW CREATE ROW POLICY rp_totime_alter ON t_rp_totime_alter;
SELECT id FROM t_rp_totime_alter ORDER BY id;

-- A policy created at the default keeps the bare `toTime`.
CREATE ROW POLICY rp_totime_default ON t_rp_totime_default USING toUInt32(toTime(dt)) < 43200 TO ALL;
SELECT 'created at the default';
SHOW CREATE ROW POLICY rp_totime_default ON t_rp_totime_default;
SELECT id FROM t_rp_totime_default ORDER BY id;

DROP ROW POLICY rp_totime ON t_rp_totime;
DROP ROW POLICY rp_totime_hour ON t_rp_totime_hour;
DROP ROW POLICY rp_totime_alter ON t_rp_totime_alter;
DROP ROW POLICY rp_totime_default ON t_rp_totime_default;
DROP ROW POLICY rp_totime_name ON t_rp_totime_name;
DROP ROW POLICY rp_totime_column ON t_rp_totime_column;

DROP TABLE t_rp_totime;
DROP TABLE t_rp_totime_hour;
DROP TABLE t_rp_totime_alter;
DROP TABLE t_rp_totime_default;
DROP TABLE t_rp_totime_name;
DROP TABLE t_rp_totime_column;
