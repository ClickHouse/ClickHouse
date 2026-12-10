-- The feature is disabled by default: `system.columns` has no `uuid` column and `COLUMN_UUID`
-- is rejected, so that a table can never store column UUIDs the server does not admit to support.

SELECT count() FROM system.columns WHERE database = 'system' AND table = 'columns' AND name = 'uuid';

DROP TABLE IF EXISTS t_uuid_for_columns_disabled;

CREATE TABLE t_uuid_for_columns_disabled (id UInt64 COLUMN_UUID '11111111-1111-1111-1111-111111111111') ENGINE = MergeTree ORDER BY id; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_uuid_for_columns_disabled (id UInt64) ENGINE = MergeTree ORDER BY id;

ALTER TABLE t_uuid_for_columns_disabled ADD COLUMN value String COLUMN_UUID '22222222-2222-2222-2222-222222222222'; -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_uuid_for_columns_disabled ADD COLUMN value String;

ALTER TABLE t_uuid_for_columns_disabled MODIFY COLUMN value String COLUMN_UUID '22222222-2222-2222-2222-222222222222'; -- { serverError BAD_ARGUMENTS }

-- The stored definition carries no `COLUMN_UUID` clause.
SELECT 'COLUMN_UUID' NOT IN (SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND table = 't_uuid_for_columns_disabled');

DROP TABLE t_uuid_for_columns_disabled;
