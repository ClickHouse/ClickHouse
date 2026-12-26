#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: exercises S3 disks, which are not compiled into the fast-test build.
#
# `external_id` is part of the STS assume-role triple (`role_arn`, `role_session_name`,
# `external_id`). In a dynamic `disk(...)` definition it is a value supplied by the query
# itself, like the key pair next to it, so the disk is not refused under the user-query S3
# credential restriction.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"
TABLE="s3_external_id_hardening_${DB}"
DISK="s3_external_id_disk_${DB}"

cleanup() {
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${TABLE}"
}
trap cleanup EXIT
cleanup

# Without a `role_arn` no STS assume-role happens, so the disk works against the local minio.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_literal', type = s3,
        endpoint = 'http://localhost:11111/test/${DB}_literal/',
        access_key_id = 'clickhouse', secret_access_key = 'clickhouse',
        external_id = 'literal_external_id')
"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${TABLE} VALUES (1), (2), (3)"
$CLICKHOUSE_CLIENT -q "SELECT sum(x) FROM ${TABLE}"
