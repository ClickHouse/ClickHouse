-- { echo }

-- A cast to JSON must keep the instant of a typed DateTime path when the path changes its type and time zone.
SELECT toUnixTimestamp(CAST('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(d DateTime64(0, ''Asia/Tokyo''))').d);
SELECT toUnixTimestamp(CAST('{"d":"2026-01-01 00:00:00"}'::JSON(d Nullable(DateTime64(3, 'UTC'))), 'JSON(d LowCardinality(Nullable(DateTime(''Asia/Tokyo''))))').d) SETTINGS json_use_optimized_type_conversion = 0, allow_suspicious_low_cardinality_types = 1;
-- Also through accurateCastOrNull and without the optimized conversion, which both write the JSON as text and parse it back.
SELECT toUnixTimestamp(accurateCastOrNull('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(d DateTime64(3, ''Asia/Tokyo''))').d);
SELECT toUnixTimestamp(CAST('{"d":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC')), 'JSON(d DateTime64(3, ''Asia/Tokyo''))').d) SETTINGS json_use_optimized_type_conversion = 0;
-- The second 01:30 of the DST fall-back hour.
SELECT toUnixTimestamp(CAST('{"d":1793514600}'::JSON(d DateTime('America/New_York')), 'JSON(d DateTime64(0, ''America/New_York''))').d) SETTINGS json_use_optimized_type_conversion = 0;
-- The text does not depend on date_time_output_format, so every date_time_input_format reads it back, and a String path gets what a CAST to String writes.
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST('{"d":"2026-01-01 00:00:00","s":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''Asia/Tokyo''), s String)') AS j) SETTINGS json_use_optimized_type_conversion = 0, date_time_output_format = 'iso', date_time_input_format = 'basic';
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST('{"d":"2026-01-01 00:00:00","s":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''Asia/Tokyo''), s String)') AS j) SETTINGS json_use_optimized_type_conversion = 0, date_time_output_format = 'iso', date_time_input_format = 'best_effort';
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST('{"d":"2026-01-01 00:00:00","s":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''Asia/Tokyo''), s String)') AS j) SETTINGS json_use_optimized_type_conversion = 0, date_time_output_format = 'unix_timestamp';
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT accurateCastOrNull('{"d":"2026-01-01 00:00:00","s":"2026-01-01 00:00:00"}'::JSON(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''Asia/Tokyo''), s String)') AS j) SETTINGS date_time_output_format = 'iso', date_time_input_format = 'basic';
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST(tuple(toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-01 00:00:00', 'Asia/Tokyo'))::Tuple(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''UTC''), s String)') AS j) SETTINGS date_time_output_format = 'iso', date_time_input_format = 'basic';
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST(tuple(toDateTime('2026-01-01 00:00:00', 'UTC'), toDateTime('2026-01-01 00:00:00', 'Asia/Tokyo'))::Tuple(d DateTime('UTC'), s DateTime('Asia/Tokyo')), 'JSON(d DateTime64(3, ''UTC''), s String)') AS j) SETTINGS date_time_output_format = 'iso', date_time_input_format = 'best_effort';
-- A DateTime drops the fraction of a DateTime64 with every date_time_input_format, and a String keeps it. The object at a String path makes the first cast leave the optimized conversion.
SELECT toUnixTimestamp(j.d), j.s FROM (SELECT CAST('{"d":"2026-01-01 00:00:00.123","s":{"b":1}}'::JSON(d DateTime64(3, 'UTC')), 'JSON(d DateTime(''Asia/Tokyo''), s String)') AS j) SETTINGS date_time_output_format = 'unix_timestamp', date_time_input_format = 'basic';
SELECT toUnixTimestamp(j.d), toUnixTimestamp(j.a[1]), j.s FROM (SELECT accurateCastOrNull('{"d":"2026-01-01 00:00:00.123","a":["2026-01-01 00:00:00.123"],"s":"2026-01-01 00:00:00.123"}'::JSON(d Nullable(DateTime64(3, 'UTC')), a Array(DateTime64(3, 'UTC')), s DateTime64(3, 'UTC')), 'JSON(d DateTime(''Asia/Tokyo''), a Array(DateTime(''Asia/Tokyo'')), s String)') AS j) SETTINGS date_time_output_format = 'unix_timestamp', date_time_input_format = 'basic';
-- Also inside Array, Tuple, Map, Nested and JSON typed paths.
SELECT toUnixTimestamp(j.a[1]), toUnixTimestamp(tupleElement(j.t, 'd')), toUnixTimestamp(j.m['k']), toUnixTimestamp(j.n[1].d), toUnixTimestamp(j.o[1].d)
FROM (SELECT CAST('{"a":["2026-01-01 00:00:00"],"t":{"d":"2026-01-01 00:00:00"},"m":{"k":"2026-01-01 00:00:00"},"n":[{"d":"2026-01-01 00:00:00"}],"o":[{"d":"2026-01-01 00:00:00"}]}'::JSON(a Array(DateTime('UTC')), t Tuple(d DateTime('UTC')), m Map(String, DateTime('UTC')), n Nested(d DateTime('UTC')), o Array(JSON(d DateTime('UTC')))),
    'JSON(a Array(DateTime64(0, ''Asia/Tokyo'')), t Tuple(d DateTime64(0, ''Asia/Tokyo'')), m Map(String, DateTime64(0, ''Asia/Tokyo'')), n Nested(d DateTime(''Asia/Tokyo'')), o Array(JSON(d DateTime64(0, ''Asia/Tokyo''))))') AS j);
-- A nested JSON pairs the typed paths it shares with the other one, and keeps a typed path overlapping another one as is.
SELECT toUnixTimestamp(c.o[1].d) FROM (SELECT CAST('{"o":[{"d":"2026-01-01 00:00:00","y":1}]}'::JSON(o Array(JSON(d DateTime('UTC'), y UInt8))), 'JSON(o Array(JSON(d DateTime64(0, ''Asia/Tokyo''), x UInt8)))') AS c);
SELECT c.o[1].t FROM (SELECT CAST('{"o":[{"t.d":"2026-01-01 00:00:00"}]}'::JSON(o Array(JSON(t Nullable(String), `t.d` DateTime('Asia/Tokyo')))), 'JSON(o Array(JSON(t Nullable(String), `t.d` DateTime64(0, ''UTC''))))') AS c) SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0, type_json_skip_null_typed_paths = 1;
-- Without the setting, the typed path `t` reads the whole object, with the text of `t.d`.
SELECT tupleElement(CAST('{"t":{"d":"2026-01-01 00:00:00"}}'::JSON(`t.d` DateTime('Asia/Tokyo')), 'JSON(t Tuple(d String), `t.d` DateTime(''UTC''))').t, 'd') SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0;
-- With it, the object at `t` fills the typed path `t.d`.
SELECT toUnixTimestamp(CAST('{"t":{"d":"2026-01-01 00:00:00"}}'::JSON(t Tuple(d DateTime('Asia/Tokyo'))), 'JSON(t Tuple(d DateTime(''UTC'')), `t.d` DateTime(''Asia/Tokyo''))').`t.d`) SETTINGS json_use_optimized_type_conversion = 0;
-- Tuple elements are read by name.
SELECT toUnixTimestamp(tupleElement(CAST('{"t":{"a":"2026-01-01 00:00:00","b":"2026-01-01 00:00:00"}}'::JSON(t Tuple(a DateTime('Asia/Tokyo'), b String)), 'JSON(t Tuple(b DateTime(''UTC''), a DateTime(''Asia/Tokyo'')))').t, 'a'));
-- An element that does not pair keeps its text and does not hold back the ones that do.
SELECT toUnixTimestamp(tupleElement(c.t, 'd')), tupleElement(c.t, 'a'), tupleElement(c.t, 'b')
FROM (SELECT CAST('{"t":{"d":"2026-01-01 00:00:00","a":[1,2],"b":[3]}}'::JSON(t Tuple(d DateTime('UTC'), a Array(UInt8), b Dynamic)), 'JSON(t Tuple(d DateTime64(0, ''Asia/Tokyo''), a String, b Array(UInt8)))') AS c);

DROP TABLE IF EXISTS t_json_datetime_alter;
CREATE TABLE t_json_datetime_alter (j JSON(d DateTime('UTC'), t Tuple(d DateTime('UTC'), a Array(UInt8)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_datetime_alter VALUES ('{"d":"2026-01-01 00:00:00","t":{"d":"2026-01-01 00:00:00","a":[1,2]}}');
ALTER TABLE t_json_datetime_alter MODIFY COLUMN j JSON(d DateTime64(0, 'Asia/Tokyo'), t Tuple(d DateTime64(0, 'Asia/Tokyo'), a String)) SETTINGS mutations_sync = 2;
SELECT toUnixTimestamp(j.d), toUnixTimestamp(tupleElement(j.t, 'd')), tupleElement(j.t, 'a') FROM t_json_datetime_alter;
DROP TABLE t_json_datetime_alter;

-- The DateTime of a Variant also reads the text of its String.
DROP TABLE IF EXISTS t_json_datetime_variant;
CREATE TABLE t_json_datetime_variant (j JSON(v Variant(DateTime('UTC'), String))) ENGINE = Memory;
INSERT INTO t_json_datetime_variant SETTINGS date_time_input_format = 'basic' VALUES ('{"v":"2026-01-01 00:00"}');
SELECT toUnixTimestamp(variantElement(CAST(j, 'JSON(v Variant(DateTime(''Asia/Tokyo''), String))').v, 'DateTime(\'Asia/Tokyo\')')) FROM t_json_datetime_variant SETTINGS date_time_input_format = 'best_effort';
DROP TABLE t_json_datetime_variant;
