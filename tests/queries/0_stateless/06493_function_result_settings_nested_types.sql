SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

-- The map key and value, and the fields of a tuple, have independent common types.
CREATE TABLE t_map (d Date, dt DateTime) ENGINE = MergeTree ORDER BY cityHash64(map(d, dt));
INSERT INTO t_map VALUES ('2024-01-01', 1704067200);
SELECT count() FROM t_map WHERE cityHash64(map(d, dt)) = cityHash64(map(toDate('2024-01-01'), toDateTime(1704067200)))
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
DROP TABLE t_map;

CREATE TABLE t_array (d Date, dt DateTime) ENGINE = MergeTree ORDER BY cityHash64(array(tuple(d, dt)));
INSERT INTO t_array VALUES ('2024-01-01', 1704067200);
SELECT count() FROM t_array WHERE cityHash64(array(tuple(d, dt))) = cityHash64(array(tuple(toDate('2024-01-01'), toDateTime(1704067200))))
SETTINGS force_primary_key = 1, session_timezone = 'Asia/Tokyo';
DROP TABLE t_array;

-- A `Date32` and a `DateTime` in the same field do require a conversion to midnight in the session time zone.
CREATE TABLE t_dates (d Date32, dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY toUnixTimestamp(array(tuple(d), tuple(dt))[1].1) SETTINGS index_granularity = 1;
INSERT INTO t_dates VALUES ('2024-01-01', 1704067200);
SELECT count() FROM t_dates WHERE toUnixTimestamp(array(tuple(d), tuple(dt))[1].1) = 1704016800
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_dates;

-- `JSONExtract` applies the object representation only to named tuples.
CREATE TABLE t_unnamed (s String) ENGINE = MergeTree ORDER BY tupleElement(JSONExtract(s, 'Tuple(UInt64)'), 1);
INSERT INTO t_unnamed VALUES ('[1]'), ('[2]');
SELECT count() FROM t_unnamed WHERE tupleElement(JSONExtract(s, 'Tuple(UInt64)'), 1) = 1
SETTINGS force_primary_key = 1, json_extract_named_tuples_as_objects = 1;
DROP TABLE t_unnamed;

CREATE TABLE t_named (s String) ENGINE = MergeTree ORDER BY tupleElement(JSONExtract(s, 'Tuple(a UInt64)'), 1);
INSERT INTO t_named VALUES ('[1]'), ('[2]');
SELECT count() FROM t_named WHERE tupleElement(JSONExtract(s, 'Tuple(a UInt64)'), 1) = 0
SETTINGS json_extract_named_tuples_as_objects = 1;
DROP TABLE t_named;

-- `JSONExtract` parses text in the time zone of its captured format settings. The stored key uses the server's
-- settings even though the query that creates the table sets another time zone.
SELECT countEqual(result_settings, 'session_timezone') FROM system.functions WHERE name = 'JSONExtract';
SET session_timezone = 'Africa/Khartoum';
CREATE TABLE t_time (s String) ENGINE = MergeTree ORDER BY JSONExtract(s, 'DateTime');
INSERT INTO t_time VALUES ('"2024-01-01 00:00:00"');
SELECT count() FROM t_time WHERE JSONExtract(s, 'DateTime') = toDateTime('2024-01-01 00:00:00');
-- With the same time zone, changing the inactive parsing mode must keep the key usable.
SET session_timezone = '';
SELECT count() FROM t_time WHERE JSONExtract(s, 'DateTime') = toDateTime('2024-01-01 00:00:00')
SETTINGS force_primary_key = 1, json_extract_use_cast_string_to_date_time_mode = 1,
    cast_string_to_date_time_mode = 'best_effort', date_time_input_format = 'basic';
DROP TABLE t_time;

-- For a `JSON` column the extracted path is cast in the time zone of the query.
SET session_timezone = 'Africa/Khartoum';
CREATE TABLE t_object (j JSON(a String)) ENGINE = MergeTree ORDER BY JSONExtract(j, 'a', 'DateTime');
INSERT INTO t_object VALUES ('{"a":"2024-01-01 00:00:00"}');
SELECT count() FROM t_object WHERE JSONExtract(j, 'a', 'DateTime') = toDateTime('2024-01-01 00:00:00')
SETTINGS force_primary_key = 1;
SET session_timezone = '';
SELECT count() FROM t_object WHERE JSONExtract(j, 'a', 'DateTime') = toDateTime('2024-01-01 00:00:00');
DROP TABLE t_object;
