#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel-replicas
# `no-parallel-replicas`: see `04071_iceberg_orc_prewhere_crash.sh`.

# A data lake read with a PREWHERE whose columns are not used above the read, also where the PREWHERE runs after the format
# (a schema-evolved file, an ORC file of a Parquet table) and with deletes that remove every row a chunk has left.
# Data lake reads keep returning the PREWHERE inputs (see `ReadFromObjectStorageStep::canRemoveUnusedColumns`);
# this checks the results of such queries.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

EVOL_PATH="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_06323_evol"
MIXED_PATH="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_06323_mixed"
rm -rf "${EVOL_PATH}" "${MIXED_PATH}"

# Schema evolution: the first data file has `c0`, the current schema calls it `renamed_c0`.
${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_insert_into_iceberg = 1;
    CREATE TABLE t_06323_evol (c0 Int64, c1 String) ENGINE = IcebergLocal('${EVOL_PATH}', 'Parquet');
    INSERT INTO t_06323_evol SELECT number, toString(number) FROM numbers(100);
"
${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1;
    ALTER TABLE t_06323_evol RENAME COLUMN c0 TO renamed_c0;
"
${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_insert_into_iceberg = 1;
    INSERT INTO t_06323_evol SELECT number + 100, toString(number + 100) FROM numbers(50);
"

SETTINGS="SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1"
${CLICKHOUSE_CLIENT} --query "SELECT 'evol', count() FROM t_06323_evol PREWHERE renamed_c0 > 10 ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'evol', sum(toInt64(c1)) FROM t_06323_evol PREWHERE renamed_c0 > 10 ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'evol', count() FROM t_06323_evol WHERE c1 = '42' ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'evol', count() FROM t_06323_evol WHERE renamed_c0 % 3 = 1 ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'evol', sum(renamed_c0) FROM t_06323_evol WHERE length(c1) = 2 ${SETTINGS}"

# A Parquet table with an ORC data file: the reader of the ORC file gets no PREWHERE, it is applied after the format.
${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_insert_into_iceberg = 1;
    CREATE TABLE t_06323_mixed (c0 Int64, c1 String) ENGINE = IcebergLocal('${MIXED_PATH}', 'Parquet');
    INSERT INTO t_06323_mixed SELECT number, toString(number) FROM numbers(100);
    INSERT INTO TABLE FUNCTION icebergLocal('${MIXED_PATH}', 'ORC', 'c0 Int64, c1 String')
        SELECT number + 100, toString(number + 100) FROM numbers(50);
"
FROM_MIXED="icebergLocal('${MIXED_PATH}', 'Parquet', 'c0 Int64, c1 String')"
${CLICKHOUSE_CLIENT} --query "SELECT 'mixed', count() FROM ${FROM_MIXED} PREWHERE c0 > 50 ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'mixed', sum(toInt64(c1)) FROM ${FROM_MIXED} PREWHERE c0 > 50 ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'mixed', count() FROM ${FROM_MIXED} WHERE c1 = '120' ${SETTINGS}"
${CLICKHOUSE_CLIENT} --query "SELECT 'mixed', sum(c0) FROM ${FROM_MIXED} WHERE length(c1) = 3 ${SETTINGS}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_06323_evol; DROP TABLE IF EXISTS t_06323_mixed"
rm -rf "${EVOL_PATH}" "${MIXED_PATH}"

# Rows 1 and 3 of the data file are deleted, its row groups are rows 0-1, 2-3 and 4. `score > 2` leaves only row 1 in the
# first row group and `score > 0` only row 3 in the second one, so the read of the rows after them must go on.
cd "$CURDIR/data_iceberg/sirius" || exit 1
T="test/cpp/integration/data/iceberg_evolved_fields_with_deletes"
${CLICKHOUSE_LOCAL} --query "
    SELECT 'deletes', count() FROM icebergLocal('$T') PREWHERE score > 2 ${SETTINGS};
    SELECT 'deletes', count() FROM icebergLocal('$T') PREWHERE score > 0 ${SETTINGS};
    SELECT 'deletes', count() FROM icebergLocal('$T') WHERE score IS NOT NULL AND count IS NOT NULL ${SETTINGS};
"
