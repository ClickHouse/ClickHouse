#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# The latest-metadata-version cache references a table by the path of its root, so two spellings of
# one directory must reach one entry. On a filesystem a directory has many spellings: `table/./`,
# a path relative to `user_files_path` and its absolute form. Keying by the spelling of the query
# gave each of them an entry of its own, and a writer committing over one of them invalidated only
# its own, leaving the readers over the other spellings on a stale selection for the whole
# `iceberg_metadata_staleness_ms` window.
#
# The readers go through the `icebergLocal` table function rather than through tables of their own:
# a directory holds exactly one Iceberg table, and `CREATE TABLE` over a directory that already has
# metadata is rejected with `TABLE_ALREADY_EXISTS`, so a second table cannot be created over the
# same directory under a different spelling.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="${CLICKHOUSE_USER_FILES}/iceberg_path_alias/${CLICKHOUSE_DATABASE}"
rm -rf "${TABLE_DIR}"

${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1;
    SET use_iceberg_metadata_files_cache = 1, iceberg_metadata_staleness_ms = 600000;
    CREATE TABLE writer (x Int64) ENGINE = IcebergLocal('${TABLE_DIR}', 'Parquet');
    INSERT INTO writer VALUES (1);
    SELECT sum(x) FROM icebergLocal('${TABLE_DIR}/./', 'Parquet');
    SELECT sum(x) FROM icebergLocal('iceberg_path_alias/${CLICKHOUSE_DATABASE}', 'Parquet');
    INSERT INTO writer VALUES (2);
    SELECT sum(x) FROM icebergLocal('${TABLE_DIR}/./', 'Parquet');
    SELECT sum(x) FROM icebergLocal('iceberg_path_alias/${CLICKHOUSE_DATABASE}', 'Parquet');
"

rm -rf "${TABLE_DIR}"