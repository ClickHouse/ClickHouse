#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The filter of 06210_columnset_pushed_down_filter_uaf, with the set record replaced by a `SubqueryPlan` record
# of a single `ReadNothing` step. The setting carries only ready sets, so the server must reject the record.
FILTER='AQEDbGFtJAABAAMBcgEAAAACAQJzMSEAAwFBQkNERUZHSElKS0xNTk9QAQFyAQADBwABAQAAAQABQUJDREVGR0hJSktMTU5PUAMAAAALUmVhZE5vdGhpbmcAAAEBYQEAAA=='

${CLICKHOUSE_CLIENT} --query_kind secondary_query --query "
    SELECT n FROM s3Cluster('test_shard_localhost', 'http://localhost:11111/test/06849_no_such_file.csv', NOSIGN, 'CSV', 'n UInt8')
    SETTINGS cluster_table_function_pushed_down_filter = '${FILTER}'" 2>&1 | grep -o -m1 'INCORRECT_DATA'

${CLICKHOUSE_CLIENT} --query "SELECT 1"
