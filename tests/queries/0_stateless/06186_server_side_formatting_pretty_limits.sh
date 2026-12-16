#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The output is not a terminal, so the client does not limit the rows and the width of the values of the `Pretty` formats,
# and `--server-side-formatting` must not limit them either.
for query in \
    "SELECT number FROM numbers(1500) FORMAT PrettyCompact" \
    "SELECT repeat('x', 12000) AS a, 1 AS b FORMAT PrettyCompact" \
    "SELECT number FROM numbers(1500) FORMAT PrettyCompact SETTINGS output_format_pretty_max_rows = 10" \
    "SELECT repeat('x', 100) AS a FORMAT PrettyCompact SETTINGS output_format_pretty_max_value_width = 10"
do
    native=$($CLICKHOUSE_CLIENT --query "$query" | md5sum)
    formatted=$($CLICKHOUSE_CLIENT --server-side-formatting --query "$query" | md5sum)
    lines=$($CLICKHOUSE_CLIENT --server-side-formatting --query "$query" | wc -l)
    [ "$native" = "$formatted" ] && echo "same $lines" || echo "different $lines"
done

# An explicit limit of the session is kept.
$CLICKHOUSE_CLIENT --server-side-formatting --output_format_pretty_max_rows 3 --query "SELECT number FROM numbers(10) FORMAT PrettyCompactMonoBlock"

# The client shows all the rows of a streaming query, also over an explicit limit, and so must the server.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_stream (x UInt64) ENGINE = MergeTree ORDER BY x
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO t_stream SELECT number FROM numbers(10);"
query="SELECT * FROM t_stream STREAM BOUNDED FORMAT PrettyCompact SETTINGS enable_streaming_queries = 1, enable_parallel_replicas = 0, output_format_pretty_max_rows = 3"
native=$($CLICKHOUSE_CLIENT --query "$query" | md5sum)
formatted=$($CLICKHOUSE_CLIENT --server-side-formatting --query "$query" | md5sum)
[ "$native" = "$formatted" ] && echo "stream: same" || echo "stream: different"
$CLICKHOUSE_CLIENT --server-side-formatting --query "$query" | grep -c "Showed" || true
$CLICKHOUSE_CLIENT --query "DROP TABLE t_stream"
