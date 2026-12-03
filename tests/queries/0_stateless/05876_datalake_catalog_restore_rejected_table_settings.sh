#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: the DataLakeCatalog database engine requires the USE_AVRO build option.

# A `DataLakeCatalog` database whose stored definition has a table setting that a new `CREATE DATABASE` rejects, such as
# `paimon_metadata_refresh_interval_sec`, which older versions accepted, is restored from a backup. None of the statements
# connects to the catalog.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
    SET allow_database_iceberg = 1;
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_lake ENGINE = DataLakeCatalog('http://localhost:1/iceberg')
    SETTINGS catalog_type = 'rest', warehouse = 'demo', paimon_metadata_refresh_interval_sec = 0; -- { serverError BAD_ARGUMENTS }
"

# The definition is stored as an older version wrote it, in a clickhouse-local data directory that loads it on start.
data="${CLICKHOUSE_TMP:?}/05876_data"
backup="${CLICKHOUSE_TMP:?}/05876_backup"
trap 'rm -rf "${data}" "${backup}"' EXIT
mkdir -p "${data}/metadata"
cat > "${data}/metadata/lake.sql" <<SQL
ATTACH DATABASE lake
ENGINE = DataLakeCatalog('http://localhost:1/iceberg')
SETTINGS catalog_type = 'rest', warehouse = 'demo', paimon_metadata_refresh_interval_sec = 0
SQL

$CLICKHOUSE_LOCAL --path="${data}" -m -q "
    BACKUP DATABASE lake TO File('${backup}') FORMAT Null;
    RESTORE DATABASE lake AS lake_restored FROM File('${backup}') FORMAT Null;
    SELECT engine_full LIKE '%paimon_metadata_refresh_interval_sec = 0%' FROM system.databases WHERE name = 'lake_restored';
" -- --backups.allowed_path="${backup}"
