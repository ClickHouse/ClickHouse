-- Tags: no-replicated-database, no-shared-merge-tree
-- `table_readonly` is a plain MergeTree setting.

CREATE TABLE src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO src VALUES (1, 'a');
ALTER TABLE src MODIFY SETTING table_readonly = 1;
BACKUP TABLE src TO Disk('backups', {CLICKHOUSE_DATABASE_1:String}) FORMAT Null;

-- A RESTORE cannot tell an existing table from the one it creates, unless `create_table = 'create'`.
RESTORE TABLE src AS restored_default FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) FORMAT Null; -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }
SELECT 'restored_default', count() FROM restored_default;

-- With `create_table = 'create'` the RESTORE creates the table and fills it, and the restored table is read-only.
RESTORE TABLE src AS restored FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS create_table = 'create' FORMAT Null;
SELECT 'restored', id, s FROM restored ORDER BY id;
INSERT INTO restored VALUES (2, 'b'); -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }

-- A RESTORE into an existing read-only table is rejected, as INSERT and ATTACH PARTITION are.
RESTORE TABLE src AS restored FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS create_table = 'create' FORMAT Null; -- { serverError TABLE_ALREADY_EXISTS }
RESTORE TABLE src AS restored FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1 FORMAT Null; -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }
SELECT 'restored after append', count() FROM restored;

CREATE TABLE empty_readonly (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS table_readonly = 1;
RESTORE TABLE src AS empty_readonly FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }
RESTORE TABLE src AS empty_readonly FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS create_table = 0, allow_different_table_def = 1 FORMAT Null; -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }
SELECT 'empty_readonly', count() FROM empty_readonly;

-- So is a RESTORE from a backup without data.
CREATE TABLE src_empty (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
BACKUP TABLE src_empty TO Disk('backups', {CLICKHOUSE_DATABASE_2:String}) FORMAT Null;
RESTORE TABLE src_empty AS empty_readonly FROM Disk('backups', {CLICKHOUSE_DATABASE_2:String}) SETTINGS create_table = 0, allow_different_table_def = 1 FORMAT Null; -- { serverError TABLE_IS_PERMANENTLY_READ_ONLY }

-- The same RESTORE works once the table is writable.
ALTER TABLE empty_readonly MODIFY SETTING table_readonly = 0;
RESTORE TABLE src AS empty_readonly FROM Disk('backups', {CLICKHOUSE_DATABASE_1:String}) SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT 'empty_readonly after toggle', id, s FROM empty_readonly ORDER BY id;
