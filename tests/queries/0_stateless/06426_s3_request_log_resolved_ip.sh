#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3 (MinIO)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `enable_s3_requests_logging`, the log of an ordinary S3 request must contain the resolved IP of the endpoint.
${CLICKHOUSE_CLIENT} --enable_s3_requests_logging 1 --send_logs_level test -q "
    SELECT count() FROM s3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_no_such_key.csv', 'CSV', 'x UInt8') SETTINGS s3_ignore_file_doesnt_exist = 1
" 2>&1 | grep -q -E "Send S3 request to: http://localhost:11111/test/.* \(IP: [^)]+:11111\)" && echo "OK"
