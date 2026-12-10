#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

# `s3_truncate_on_insert` and `s3_create_new_file_on_insert` in the `SETTINGS` clause of an S3 table are checked
# against the settings constraints of the user who creates the table, but not when the stored definition is loaded.
# The profile name is qualified with $CLICKHOUSE_DATABASE so the test can run in parallel.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PROFILE="p_05964_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP TABLE IF EXISTS s3_05964_constrained;
        DROP TABLE IF EXISTS s3_05964_allowed;
        DROP TABLE IF EXISTS s3_05964_stored;
        DROP SETTINGS PROFILE IF EXISTS ${PROFILE};
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${PROFILE} SETTINGS s3_truncate_on_insert = 0 CONST"

# Created without the constraint, then loaded again under it.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE s3_05964_stored (a UInt64)
    ENGINE = S3(s3_conn, filename = currentDatabase() || '/05964_stored.parquet', format = Parquet)
    SETTINGS s3_truncate_on_insert = 1"

${CLICKHOUSE_CLIENT} -m -q "
    SET profile = '${PROFILE}';

    CREATE TABLE s3_05964_constrained (a UInt64)
    ENGINE = S3(s3_conn, filename = currentDatabase() || '/05964_constrained.parquet', format = Parquet)
    SETTINGS s3_truncate_on_insert = 1; -- { serverError SETTING_CONSTRAINT_VIOLATION }

    CREATE TABLE s3_05964_allowed (a UInt64)
    ENGINE = S3(s3_conn, filename = currentDatabase() || '/05964_allowed.parquet', format = Parquet)
    SETTINGS s3_truncate_on_insert = 0, s3_create_new_file_on_insert = 1;

    DETACH TABLE s3_05964_stored;
    ATTACH TABLE s3_05964_stored;

    SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 's3_05964_%' ORDER BY name;
"
