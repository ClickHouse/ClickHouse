#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the PostgreSQL, MySQL and DataLakeCatalog database engines

# A new database stores the value that an expression engine argument had at CREATE, because ATTACH and a restart load
# the stored definition again. MySQL and DataLakeCatalog connect at CREATE, so they are attached with a full definition.
# clickhouse-local with its own path: these databases are not reachable, so they stay out of the server's system tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP}/06069_data"
rm -rf "$DATA"
mkdir -p "$DATA"

${CLICKHOUSE_LOCAL} --path "$DATA" -n -q "
SET use_hive_partitioning = 1, enable_database_materialized_postgresql = 1, allow_database_iceberg = 1;
CREATE NAMED COLLECTION nc_pg AS host = '127.0.0.1', port = 1, user = 'u';
CREATE NAMED COLLECTION nc_my AS host = '127.0.0.1', port = 1, user = 'u', password = 'p';
CREATE NAMED COLLECTION nc_s3 AS no_sign_request = 1;
CREATE NAMED COLLECTION nc_remote AS host = '127.0.0.1', port = 1;

CREATE DATABASE db_pg ENGINE = PostgreSQL('127.0.0.1:1', 'd', 'u', concat('SEC', 'RET1'), if(getSetting('use_hive_partitioning'), 'sa', 'sb'), sslmode = if(getSetting('use_hive_partitioning'), 'require', 'disable'));
CREATE DATABASE db_pg_nc ENGINE = PostgreSQL(nc_pg, database = 'd', password = concat('SEC', 'RET2'), schema = if(getSetting('use_hive_partitioning'), 'sa', 'sb'));
-- An override key can be an expression as well.
CREATE DATABASE db_pg_key ENGINE = PostgreSQL(nc_pg, database = 'd', password = 'p', if(getSetting('use_hive_partitioning'), 'schema', 'x_unused') = 'sa');
-- A full ATTACH over a stored definition does not rewrite it, so it changes nothing there.
CREATE DATABASE db_pg_full_attach ENGINE = PostgreSQL('127.0.0.1:1', 'd', 'u', 'p', 'sa');
DETACH DATABASE db_pg_full_attach;
ATTACH DATABASE db_pg_full_attach ENGINE = PostgreSQL('127.0.0.1:1', 'd', 'u', 'p', if(getSetting('use_hive_partitioning'), 'sa', 'sb'));
CREATE DATABASE db_mpg ENGINE = MaterializedPostgreSQL('127.0.0.1:1', if(getSetting('use_hive_partitioning'), 'da', 'db'), 'u', 'p', sslmode = if(getSetting('use_hive_partitioning'), 'require', 'disable'));
CREATE DATABASE db_mpg_nc ENGINE = MaterializedPostgreSQL(nc_pg, password = 'p', database = if(getSetting('use_hive_partitioning'), 'da', 'db'));
-- A MySQL or DataLakeCatalog database connects at CREATE; a full ATTACH, also a new definition, does not.
ATTACH DATABASE db_my ENGINE = MySQL('127.0.0.1:1', 'd', 'u', 'p', ssl_key_passphrase = if(getSetting('use_hive_partitioning'), '', 'x'));
ATTACH DATABASE db_my_nc ENGINE = MySQL(nc_my, database = if(getSetting('use_hive_partitioning'), 'da', 'db'));
ATTACH DATABASE db_datalake ENGINE = DataLakeCatalog(if(getSetting('use_hive_partitioning'), 'http://127.0.0.1:1/a', 'http://127.0.0.1:1/b')) SETTINGS catalog_type = 'rest', warehouse = 'w';
CREATE DATABASE db_s3 ENGINE = S3(if(getSetting('use_hive_partitioning'), 'http://127.0.0.1:1/a/', 'http://127.0.0.1:1/b/'));
CREATE DATABASE db_s3_nc ENGINE = S3(nc_s3, url = if(getSetting('use_hive_partitioning'), 'http://127.0.0.1:1/a/', 'http://127.0.0.1:1/b/'));
CREATE DATABASE db_remote_nc ENGINE = Remote(nc_remote, database = if(getSetting('use_hive_partitioning'), 'da', 'db'));
-- Literals and identifiers stay as written.
CREATE DATABASE db_pg_literal ENGINE = PostgreSQL('127.0.0.1:1', d, 'u', 'p', 'sa', sslmode = 'require');

SELECT name, engine_full FROM system.databases WHERE name LIKE 'db\_%' ORDER BY name FORMAT TSV;

SET use_hive_partitioning = 0;
DETACH DATABASE db_my; ATTACH DATABASE db_my;
DETACH DATABASE db_s3; ATTACH DATABASE db_s3;
DETACH DATABASE db_s3_nc; ATTACH DATABASE db_s3_nc;
DETACH DATABASE db_pg_key; ATTACH DATABASE db_pg_key;
SELECT 'attach', name, engine_full FROM system.databases WHERE name IN ('db_my', 'db_s3', 'db_s3_nc', 'db_pg_key') ORDER BY name FORMAT TSV;
"

${CLICKHOUSE_LOCAL} --path "$DATA" --use_hive_partitioning=0 -n -q "
SELECT 'restart', name, engine_full FROM system.databases WHERE name LIKE 'db\_%' ORDER BY name FORMAT TSV;
SELECT 'secrets shown', count() FROM system.databases WHERE engine_full LIKE '%' || 'SEC' || 'RET' || '%';
"

# An override key that evaluates to an empty string is rejected by the engine, as with a literal key.
${CLICKHOUSE_LOCAL} --path "$DATA" -q "CREATE DATABASE db_empty_key ENGINE = PostgreSQL(nc_pg, database = 'd', password = 'p', concat('', '') = 'x')" 2>&1 | grep -o -m1 '(BAD_ARGUMENTS)'

rm -rf "$DATA"
