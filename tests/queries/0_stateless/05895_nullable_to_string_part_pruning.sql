DROP TABLE IF EXISTS nullable_enum_to_string;

SET use_statistics_for_part_pruning = 1;
SET materialize_statistics_on_insert = 1;

-- The numeric codes and the string labels sort in opposite orders.
CREATE TABLE nullable_enum_to_string (c Nullable(Enum8('b' = 1, 'B' = 2)))
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'basic';

INSERT INTO nullable_enum_to_string VALUES ('b'), ('B');

SELECT count() FROM nullable_enum_to_string WHERE toString(c) = 'b';
SELECT count() FROM nullable_enum_to_string WHERE toString(c) >= '_a';

DROP TABLE nullable_enum_to_string;

DROP TABLE IF EXISTS nullable_temporal_to_string;
SET enable_time_time64_type = 1;

-- A NULL in the same part would make the upper bound unbounded and mask the pruning bug.
CREATE TABLE nullable_temporal_to_string (p UInt8, t Nullable(Time), dt Nullable(DateTime('Europe/Berlin')))
ENGINE = MergeTree PARTITION BY p ORDER BY tuple() SETTINGS auto_statistics_types = 'basic';

-- The hour grows to three digits, and the Berlin clock turns back from 02:30 to 02:10.
INSERT INTO nullable_temporal_to_string VALUES (0, '99:00:00', 1729989000), (0, '100:00:00', 1729991400), (1, NULL, NULL);

SELECT count() FROM nullable_temporal_to_string WHERE toString(t) >= '99:';
SELECT count() FROM nullable_temporal_to_string WHERE toString(dt) >= '2024-10-27 02:20:00';

DROP TABLE nullable_temporal_to_string;

DROP TABLE IF EXISTS nullable_utc_to_string;
CREATE TABLE nullable_utc_to_string (dt Nullable(DateTime('UTC')))
ENGINE = MergeTree ORDER BY dt SETTINGS allow_nullable_key = 1, auto_statistics_types = 'basic';

-- UTC order is the reverse of the formatted Berlin time across the DST rollback.
INSERT INTO nullable_utc_to_string VALUES (1729989000), (1729991400);

SELECT toString(dt, 'Europe/Berlin') AS s FROM nullable_utc_to_string ORDER BY s LIMIT 1
SETTINGS optimize_read_in_order = 1;
SELECT count() FROM nullable_utc_to_string WHERE toString(dt, 'Europe/Berlin') >= '2024-10-27 02:20:00'
SETTINGS use_primary_key = 1, use_statistics_for_part_pruning = 0;
SELECT count() FROM nullable_utc_to_string WHERE toString(dt, 'Europe/Berlin') >= '2024-10-27 02:20:00'
SETTINGS use_primary_key = 0, use_statistics_for_part_pruning = 1;

DROP TABLE nullable_utc_to_string;

DROP TABLE IF EXISTS to_string_timezone_key;
CREATE TABLE to_string_timezone_key (tz String) ENGINE = MergeTree ORDER BY tz;
INSERT INTO to_string_timezone_key VALUES ('Asia/Tokyo'), ('UTC');

-- With a constant timestamp, sorting the timezone names would put Tokyo before UTC.
SELECT toString(toDateTime(1729989000, 'UTC'), tz) AS s FROM to_string_timezone_key ORDER BY s LIMIT 1
SETTINGS optimize_read_in_order = 1;

DROP TABLE to_string_timezone_key;
