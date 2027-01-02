-- The dependency analysis of a CREATE statement reads the arguments of `cluster()` to find the local
-- tables that the new definition refers to (src/Databases/DDLDependencyVisitor.cpp, visitRemoteFunction).
-- `test_shard_localhost` has one local shard, so the analysis takes the local-table path and reads a
-- database and a table name out of the arguments, the way the table function does.
-- Expected behaviour of the table function: docs/reference/functions/table-functions/cluster.mdx, it
-- returns the dataset of the cluster, which for one local shard is the local table. An empty database
-- argument stands for the current database (src/Storages/Distributed/parseRemoteFunctionArguments.cpp).
-- So every view below is created and reads the two rows of `src`, whether or not the analysis could
-- resolve the arguments; the view whose arguments it does resolve becomes a referential dependency of
-- `src`, which `check_referential_table_dependencies = 1` then protects against a DROP.

DROP TABLE IF EXISTS src;

CREATE TABLE src (x UInt8) ENGINE = Memory;
INSERT INTO src VALUES (1), (2);

-- The database argument is the empty string; the table function reads it as the current database.
CREATE VIEW v_empty_db AS SELECT x FROM cluster('test_shard_localhost', '', 'src');
SELECT count(), sum(x) FROM v_empty_db;

-- The database argument is a custom setting of this session. The dependency analysis evaluates the
-- arguments without the settings of the session, so it cannot read this one.
SET SQL_ddl_dependency_database = '';
CREATE VIEW v_setting_db AS SELECT x FROM cluster('test_shard_localhost', getSetting('SQL_ddl_dependency_database'), 'src');
SELECT count(), sum(x) FROM v_setting_db;

-- A database argument without a dot names a database, so the table is the next argument; that argument
-- is a custom setting here.
SET SQL_ddl_dependency_table = 'src';
CREATE VIEW v_setting_table AS SELECT x FROM cluster('test_shard_localhost', currentDatabase(), getSetting('SQL_ddl_dependency_table'));
SELECT count(), sum(x) FROM v_setting_table;

-- Both names are written out, so the analysis records `src` as a dependency of this view.
CREATE VIEW v_local AS SELECT x FROM cluster('test_shard_localhost', currentDatabase(), 'src');
SELECT count(), sum(x) FROM v_local;

SELECT count() FROM system.tables WHERE database = currentDatabase() AND engine = 'View';

SET check_referential_table_dependencies = 1;
DROP TABLE src; -- { serverError HAVE_DEPENDENT_OBJECTS }

DROP VIEW v_local;
DROP VIEW v_setting_table;
DROP VIEW v_setting_db;
DROP VIEW v_empty_db;
DROP TABLE src;
