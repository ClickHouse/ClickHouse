#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The partition of a row does not depend on the `session_timezone` of the user who inserts it.
# The local dates in these two time zones always differ.

url="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (n UInt32) ENGINE = S3('$url/{_partition_id}.csv', NOSIGN, 'CSV')
        PARTITION BY concat(toString(toDate(toDateTime(n))), '_', toString(toDate(n)));
    INSERT INTO t SETTINGS session_timezone = 'Pacific/Kiritimati', s3_truncate_on_insert = 1 VALUES (1700000000);
    INSERT INTO t SETTINGS session_timezone = 'Pacific/Pago_Pago', s3_truncate_on_insert = 1 VALUES (1700000000);
    INSERT INTO t SETTINGS session_timezone = '', s3_truncate_on_insert = 1 VALUES (1700000000);
    SELECT count(), uniqExact(_file) FROM s3('$url/*.csv', NOSIGN, 'CSV', 'n UInt32');
    DROP TABLE t;
"
