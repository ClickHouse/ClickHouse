#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-asan, no-ubsan
# no-fasttest: needs the Avro format.
# no-msan, no-asan, no-ubsan: the analysis of a type this deep takes minutes under these sanitizers.

# Every subquery wraps the column of the previous one into more arrays, so the depth of the type is the product
# of two depths that the limits of the parser bound separately. Writing such a column must end in an exception.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 -c "
query = 'SELECT 1 AS x'
for _ in range(30):
    query = 'SELECT ' + '[' * 200 + 'x' + ']' * 200 + ' AS x FROM (' + query + ')'
print(query + ' FORMAT Avro')" | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary @- | grep -a -o -m1 'TOO_DEEP_RECURSION'

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1"
