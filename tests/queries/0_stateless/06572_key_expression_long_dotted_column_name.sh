#!/usr/bin/env bash

# The memory for analyzing a key must not grow with the square or the cube of the number of dots in the name of its column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

name=$(seq -f 'c%04g' 1 800 | paste -sd. -)
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$RANDOM$RANDOM"

${CLICKHOUSE_CLIENT} --query_id "$query_id" --query "CREATE TABLE t (\`$name\` UInt8, y UInt8) ENGINE = MergeTree ORDER BY \`$name\`"

${CLICKHOUSE_CLIENT} --query "
SELECT 'sorting key', sorting_key = '\`$name\`' FROM system.tables WHERE database = currentDatabase() AND name = 't';

SYSTEM FLUSH LOGS query_log;
SELECT 'memory usage', if(memory_usage < 100000000, 'OK', toString(memory_usage))
FROM system.query_log
WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type = 'QueryFinish';

DROP TABLE t;
"

# The name in the key can also be shorter than the names of the columns that it reads: `n` is all columns of a `Nested`.
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE t_nested (y UInt8, \`n.a\` Array(UInt8), \`n.b\` Array(UInt8)) ENGINE = MergeTree ORDER BY length(n);
SELECT 'nested sorting key', sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_nested';
DROP TABLE t_nested;
"
