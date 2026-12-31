#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# `no-parallel-replicas`: see the comment in `04071_iceberg_orc_prewhere_crash.sh`.

# A `LowCardinality` type whose nested type is read back from Iceberg as a type that cannot be inside `LowCardinality`
# (`timestamp` is read as `DateTime64(6)`) is rejected, instead of silently losing `LowCardinality` on read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_lc_unsupported_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
BAD="t_lc_unsupported_bad_${CLICKHOUSE_DATABASE}_${RANDOM}"
BAD_PATH="${USER_FILES_PATH}/${BAD}/"

function query()
{
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_suspicious_low_cardinality_types=1 --print_pretty_type_names=0 --query "$1"
}

function cleanup()
{
    query "DROP TABLE IF EXISTS ${TABLE}; DROP TABLE IF EXISTS ${BAD}"
    rm -rf "${USER_FILES_PATH:?}/${TABLE}/" "${USER_FILES_PATH:?}/${BAD}/"
}
cleanup

query "CREATE TABLE ${BAD} (ts LowCardinality(DateTime)) ENGINE = IcebergLocal('${BAD_PATH}', 'Parquet')" 2>&1 | grep -o -F 'BAD_ARGUMENTS' | head -1
query "CREATE TABLE ${BAD} (a Array(LowCardinality(DateTime))) ENGINE = IcebergLocal('${BAD_PATH}', 'Parquet')" 2>&1 | grep -o -F 'BAD_ARGUMENTS' | head -1

query "
    CREATE TABLE ${TABLE} (ts DateTime64(6), d LowCardinality(Date)) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    INSERT INTO ${TABLE} VALUES ('2026-01-01 00:00:00', '2026-01-02')"
query "ALTER TABLE ${TABLE} MODIFY COLUMN ts LowCardinality(DateTime)" 2>&1 | grep -o -F 'BAD_ARGUMENTS' | head -1
query "SELECT ts, d, toTypeName(ts), toTypeName(d) FROM ${TABLE}"

cleanup
