-- Tags: no-parallel, no-replicated-database
-- Tag no-parallel: creates and drops server-global named collections with fixed names.
-- Tag no-replicated-database: CREATE NAMED COLLECTION is not replicated.
--
-- The named collection form of `jdbc` and `odbc` accepts pairs of alias keys, and giving both names
-- of a pair, or none of them, is rejected while the arguments are parsed. Expected behaviour source:
-- `src/TableFunctions/ITableFunctionXDBC.cpp`, the comment "Both aliases cannot be specified
-- simultaneously" above the `external_database`/`schema` check, and the documented key names of
-- `odbc(named_collection)` in the FunctionDocumentation of `registerTableFunctionODBC`
-- (`datasource` and `connection_settings` are aliases there, exactly one of them is required).
-- Nothing is connected: every statement below fails in `parseArguments`, before the XDBC bridge is
-- started, so neither `clickhouse-jdbc-bridge` nor `clickhouse-odbc-bridge` is needed.

DROP NAMED COLLECTION IF EXISTS nc_jdbc_both_db_06140;
DROP NAMED COLLECTION IF EXISTS nc_jdbc_both_table_06140;
DROP NAMED COLLECTION IF EXISTS nc_odbc_two_conn_06140;
DROP NAMED COLLECTION IF EXISTS nc_odbc_no_conn_06140;

-- jdbc: `external_database` and its alias `schema` together.
CREATE NAMED COLLECTION nc_jdbc_both_db_06140 AS
    datasource = 'ds', external_database = 'ed', schema = 'sc';
SELECT * FROM jdbc(nc_jdbc_both_db_06140); -- { serverError BAD_ARGUMENTS }

-- jdbc: `external_database` alone is accepted, `external_table` and its alias `table` together are not.
CREATE NAMED COLLECTION nc_jdbc_both_table_06140 AS
    datasource = 'ds', external_database = 'ed', external_table = 'et', table = 'tb';
SELECT * FROM jdbc(nc_jdbc_both_table_06140); -- { serverError BAD_ARGUMENTS }

-- odbc: both connection keys, while exactly one is required.
CREATE NAMED COLLECTION nc_odbc_two_conn_06140 AS
    datasource = 'ds', connection_settings = 'cs';
SELECT * FROM odbc(nc_odbc_two_conn_06140); -- { serverError BAD_ARGUMENTS }

-- odbc: neither connection key.
CREATE NAMED COLLECTION nc_odbc_no_conn_06140 AS
    external_table = 'et';
SELECT * FROM odbc(nc_odbc_no_conn_06140); -- { serverError BAD_ARGUMENTS }

DROP NAMED COLLECTION nc_jdbc_both_db_06140;
DROP NAMED COLLECTION nc_jdbc_both_table_06140;
DROP NAMED COLLECTION nc_odbc_two_conn_06140;
DROP NAMED COLLECTION nc_odbc_no_conn_06140;
