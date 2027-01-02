-- Both instants display as 2024-10-27 02:30:00 in Amsterdam.
SET optimize_functions_to_subcolumns = 1;
DROP TABLE IF EXISTS t_datetime64_key;
CREATE TABLE t_datetime64_key (m Map(DateTime64(0, 'Europe/Amsterdam'), String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_datetime64_key
SELECT map(toDateTime64(1729989000, 0, 'Europe/Amsterdam'), 'first',
           toDateTime64(1729992600, 0, 'Europe/Amsterdam'), 'second');

SELECT m[toDateTime64(1729989000, 0, 'Europe/Amsterdam')], m[toDateTime64(1729992600, 0, 'Europe/Amsterdam')]
FROM t_datetime64_key;
DROP TABLE t_datetime64_key;

-- Preserve fractional seconds as well as the occurrence of the repeated hour.
CREATE TABLE t_datetime64_key (m Map(DateTime64(3, 'Europe/Amsterdam'), String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_datetime64_key
SELECT map(fromUnixTimestamp64Milli(1729989000123, 'Europe/Amsterdam'), 'first',
           fromUnixTimestamp64Milli(1729992600123, 'Europe/Amsterdam'), 'second',
           fromUnixTimestamp64Milli(1729992600124, 'Europe/Amsterdam'), 'next');

SELECT m[fromUnixTimestamp64Milli(1729989000123, 'Europe/Amsterdam')],
       m[fromUnixTimestamp64Milli(1729992600123, 'Europe/Amsterdam')],
       m[fromUnixTimestamp64Milli(1729992600124, 'Europe/Amsterdam')]
FROM t_datetime64_key;

DROP TABLE t_datetime64_key;
