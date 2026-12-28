#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A serialized filter: a lambda whose body has an unused `Set` constant, then the record of this set.
# The server removes the unused node before it makes the set, and it must not use the freed `ColumnSet`.
FILTER='AQEDbGFtJAABAAMBcgEAAAACAQJzMSEAAwFBQkNERUZHSElKS0xNTk9QAQFyAQADBwABAQAAAQABQUJDREVGR0hJSktMTU5PUAIBAQEA'

# Only a secondary query reads this setting. The query can fail, the server must stay alive.
# The unused node is removed only with `compile_expressions`, and the test runner randomizes this setting.
${CLICKHOUSE_CLIENT} --query_kind secondary_query --query "
    SELECT n FROM s3Cluster('test_shard_localhost', 'http://localhost:11111/test/06210_no_such_file.csv', NOSIGN, 'CSV', 'n UInt8')
    SETTINGS cluster_table_function_pushed_down_filter = '${FILTER}', compile_expressions = 1" > /dev/null 2>&1

${CLICKHOUSE_CLIENT} --query "SELECT 1"
