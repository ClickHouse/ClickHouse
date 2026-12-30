-- The feature is disabled by default: `system.columns` has no `uuid` column and `COLUMN_UUID`
-- is rejected, so that a table can never store column UUIDs the server does not admit to support.

SELECT count() FROM system.columns WHERE database = 'system' AND table = 'columns' AND name = 'uuid';

DROP TABLE IF EXISTS t_uuid_for_columns_disabled;

CREATE TABLE t_uuid_for_columns_disabled (id UInt64 COLUMN_UUID '11111111-1111-1111-1111-111111111111') ENGINE = MergeTree ORDER BY id; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled (id UInt64) ENGINE = MergeTree ORDER BY id;

CREATE TABLE t_uuid_for_columns_disabled_nil (id UInt64 COLUMN_UUID '00000000-0000-0000-0000-000000000000') ENGINE = MergeTree ORDER BY id; -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_uuid_for_columns_disabled ADD COLUMN value String COLUMN_UUID '22222222-2222-2222-2222-222222222222'; -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_uuid_for_columns_disabled ADD COLUMN value_nil String COLUMN_UUID '00000000-0000-0000-0000-000000000000'; -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_uuid_for_columns_disabled ADD COLUMN value String;

ALTER TABLE t_uuid_for_columns_disabled MODIFY COLUMN value String COLUMN_UUID '22222222-2222-2222-2222-222222222222'; -- { serverError BAD_ARGUMENTS }

-- The rendered definition carries no `COLUMN_UUID` clause (the stored metadata is checked by the
-- restart integration test).
SELECT count() FROM system.tables WHERE database = currentDatabase() AND table = 't_uuid_for_columns_disabled' AND position(create_table_query, 'COLUMN_UUID') = 0;

DROP TABLE t_uuid_for_columns_disabled;

-- A full-definition `ATTACH` is user input as well, so an explicit `COLUMN_UUID` is rejected there too.
ATTACH TABLE t_uuid_for_columns_attach UUID 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa' (x UInt8 COLUMN_UUID 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb') ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

ATTACH TABLE t_uuid_for_columns_attach_from FROM 'nonexistent_uuid_attach/' (x UInt8 COLUMN_UUID 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb') ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

ATTACH TABLE t_uuid_for_columns_attach_from_nil FROM 'nonexistent_uuid_attach/' (x UInt8 COLUMN_UUID '00000000-0000-0000-0000-000000000000') ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

-- TimeSeries INNER COLUMNS are user-written declarations too; reject them before creating inner tables.
SET enable_time_series_table = 1;
CREATE TABLE t_uuid_for_columns_ts_inner ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 COLUMN_UUID 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND (name = 't_uuid_for_columns_ts_inner' OR name LIKE '.inner_id.%');

-- A table-function structure string is a user-written declaration list as well.
CREATE TABLE t_uuid_for_columns_disabled_generate_random AS generateRandom('x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222'''); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled_generate_random_nil AS generateRandom('x UInt8 COLUMN_UUID ''00000000-0000-0000-0000-000000000000'''); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled_generate_random_outer (x UInt8) AS generateRandom('x UInt8 COLUMN_UUID ''00000000-0000-0000-0000-000000000000'''); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled_format (x UInt8) AS format('CSV', 'x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222''', '1'); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled_null (x UInt8) AS null('x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222'''); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled_file AS file('nonexistent_uuid_structure.csv', 'CSV', 'x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222'''); -- { serverError BAD_ARGUMENTS }

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t AS generateRandom('x UInt8 COLUMN_UUID ''22222222-2222-4222-8222-222222222222'''); -- { serverError BAD_ARGUMENTS }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('t_uuid_for_columns_disabled_generate_random', 't_uuid_for_columns_disabled_generate_random_nil', 't_uuid_for_columns_disabled_generate_random_outer', 't_uuid_for_columns_disabled_format', 't_uuid_for_columns_disabled_null', 't_uuid_for_columns_disabled_file');

-- `headers(...)` is an optional URL argument, not a structure; rendering must not evaluate it.
CREATE TABLE t_uuid_for_columns_disabled_url_headers (x UInt8) AS url('http://127.0.0.1:1/file.csv', 'CSV', headers('X-Example' = 'example'));
SELECT count() FROM system.tables WHERE database = currentDatabase() AND table = 't_uuid_for_columns_disabled_url_headers' AND position(create_table_query, 'headers') > 0;
DROP TABLE t_uuid_for_columns_disabled_url_headers;

-- The first `values` argument is a schema only if it parses and resolves as one; otherwise it is row data.
CREATE TABLE t_uuid_for_columns_disabled_values AS values('x UnknownType COLUMN_UUID ''11111111-1111-4111-8111-111111111111''', 'second');
SELECT count() FROM t_uuid_for_columns_disabled_values;
SELECT count() FROM t_uuid_for_columns_disabled_values WHERE c1 = 'x UnknownType COLUMN_UUID ''11111111-1111-4111-8111-111111111111''';
SELECT count() FROM t_uuid_for_columns_disabled_values WHERE c1 = 'second';
DROP TABLE t_uuid_for_columns_disabled_values;

CREATE TABLE t_uuid_for_columns_disabled_values_schema AS values('x UInt8 COLUMN_UUID ''11111111-1111-4111-8111-111111111111''', '1'); -- { serverError BAD_ARGUMENTS }

-- Rendering stored expressions must not reevaluate them with the current query settings.
SET max_threads = 1;
SET allow_nondeterministic_engine_arguments = 1;
CREATE TABLE t_uuid_for_columns_disabled_null_setting AS null(concat('x UInt8', substring('', 1, intDiv(1, toUInt64(getSetting('max_threads') = 1)))));
SET allow_nondeterministic_engine_arguments = 0;
SET max_threads = 2;
SHOW CREATE TABLE t_uuid_for_columns_disabled_null_setting FORMAT Null;
SELECT length(create_table_query) > 0 FROM system.tables WHERE database = currentDatabase() AND table = 't_uuid_for_columns_disabled_null_setting';
DROP TABLE t_uuid_for_columns_disabled_null_setting;

DROP TABLE IF EXISTS t_uuid_for_columns_attach;
