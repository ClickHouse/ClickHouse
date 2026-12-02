-- Tags: no-fasttest
-- Tag no-fasttest: the DataLakeCatalog database engine needs the Avro and Parquet libraries

-- A full-definition `ATTACH DATABASE` needs the same credentials of a Paimon catalog as `CREATE DATABASE`.
SET enable_database_paimon_rest_catalog = 1;
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1')
    SETTINGS catalog_type = 'paimon_rest', warehouse = 'wh'; -- { serverError BAD_ARGUMENTS }
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1')
    SETTINGS catalog_type = 'paimon_rest', warehouse = 'wh'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};
