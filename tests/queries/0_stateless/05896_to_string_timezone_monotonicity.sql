SET materialize_statistics_on_insert = 1;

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
