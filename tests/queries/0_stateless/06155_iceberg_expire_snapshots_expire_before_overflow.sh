#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows
#
# An `expire_before` timestamp whose value in milliseconds does not fit `Int64` is rejected with
# `BAD_ARGUMENTS` instead of a signed integer overflow.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_expire_snapshots=1"

TABLE="t_expire_overflow_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH:?}/${TABLE}"
rm -rf "${TABLE_PATH}"

$CH --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}/', 'Parquet')"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"

$CH --query "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(expire_before = '9223372036854775807')" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CH --query "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(expire_before = '-9223372036854775807')" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CH --query "ALTER TABLE ${TABLE} EXECUTE expire_snapshots(expire_before = '2024-06-01 00:00:00')" | grep failed_deletions_count
$CH --query "SELECT * FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
