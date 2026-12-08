#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# The latest-metadata-version cache references a table by the path of its root, so two spellings of
# one directory must reach one entry. On a filesystem a directory has many spellings: `table/./`,
# a path relative to `user_files_path` and its absolute form. Keying by the spelling of the query
# gave each of them an entry of its own, and a writer committing over one of them invalidated only
# its own, leaving the readers over the other spellings on a stale selection for the whole
# `iceberg_metadata_staleness_ms` window.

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
    CREATE TABLE reader_with_dot (x Int64) ENGINE = IcebergLocal('${TABLE_DIR}/./', 'Parquet');
    CREATE TABLE reader_relative (x Int64) ENGINE = IcebergLocal('iceberg_path_alias/${CLICKHOUSE_DATABASE}', 'Parquet');
    SELECT sum(x) FROM reader_with_dot;
    SELECT sum(x) FROM reader_relative;
    INSERT INTO writer VALUES (2);
    SELECT sum(x) FROM reader_with_dot;
    SELECT sum(x) FROM reader_relative;
"

rm -rf "${TABLE_DIR}"