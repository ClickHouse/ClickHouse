-- Tags: no-ordinary-database, no-replicated-database, no-shared-merge-tree
-- The tags are the ones of the other tests of `UNIQUE KEY`, which is not supported in these configurations.

-- `MODIFY COLUMN` that changes a default expression needs a mutation to keep the values of the existing rows
-- (`freeze_column_defaults_on_alter`). A table with `UNIQUE KEY` does not support mutations yet, so the query is
-- refused instead of changing the values of the rows that do not store the column.
-- https://github.com/ClickHouse/ClickHouse/pull/137663#discussion_r4809719932

SET enable_unique_key = 1;

DROP TABLE IF EXISTS t_frozen_unique_key;
CREATE TABLE t_frozen_unique_key (x UInt64) ENGINE = MergeTree ORDER BY x UNIQUE KEY x;
ALTER TABLE t_frozen_unique_key ADD COLUMN y UInt32;

ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT 7; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y MATERIALIZED 7; -- { serverError SUPPORT_IS_DISABLED }
SELECT name, format('[{}] [{}]', default_kind, default_expression) FROM system.columns WHERE database = currentDatabase() AND table = 't_frozen_unique_key' ORDER BY position;

SELECT '-- With the setting disabled, the default is changed';
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT 7 SETTINGS freeze_column_defaults_on_alter = 0;
SELECT name, format('[{}] [{}]', default_kind, default_expression) FROM system.columns WHERE database = currentDatabase() AND table = 't_frozen_unique_key' ORDER BY position;

SELECT '-- Another default and its removal are refused as well';
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT 8; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y REMOVE DEFAULT; -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- The queries that need no mutation are not';
-- The same default.
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT 7;
-- Not a change of the default.
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y COMMENT 'comment';
-- The previous default reads a column, so it is not recorded on any table: the rows follow the new default.
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT x + 1 SETTINGS freeze_column_defaults_on_alter = 0;
ALTER TABLE t_frozen_unique_key MODIFY COLUMN y DEFAULT x + 2;
SELECT name, format('[{}] [{}] [{}]', default_kind, default_expression, comment) FROM system.columns WHERE database = currentDatabase() AND table = 't_frozen_unique_key' ORDER BY position;

DROP TABLE t_frozen_unique_key;
