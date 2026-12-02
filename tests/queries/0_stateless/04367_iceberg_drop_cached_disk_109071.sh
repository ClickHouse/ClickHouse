#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-distributed-cache
# no-fasttest: the `s3_cache` disk needs MinIO.
# no-replicated-database, no-distributed-cache: the table uses `SETTINGS disk = ...`, as in 04208_iceberg_disk_with_cache_no_bad_cast.

# DROP TABLE with iceberg_delete_data_on_drop = 1 deletes the files of an Iceberg table on a cache disk, not only their cache entries.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

TABLE="t_04367_${CLICKHOUSE_DATABASE}_${RANDOM}"

function create_table()
{
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergS3('${TABLE}/') SETTINGS disk = 's3_cache'"
}

create_table
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} SETTINGS allow_insert_into_iceberg = 1 VALUES (1)"
${CLICKHOUSE_CLIENT} --query "SELECT x FROM ${TABLE}"
${CLICKHOUSE_CLIENT} --iceberg_delete_data_on_drop=1 --query "DROP TABLE ${TABLE} SYNC"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM s3(s3_conn, filename = 's3/${TABLE}/**', format = 'One')"
create_table && echo "re-created"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE}"
${CLICKHOUSE_CLIENT} --iceberg_delete_data_on_drop=1 --query "DROP TABLE IF EXISTS ${TABLE} SYNC"
