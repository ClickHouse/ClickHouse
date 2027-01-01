#!/usr/bin/env bash
# Tags: no-darwin
# - no-darwin - macOS has no /dev/full

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The client fails to render the progress and abandons the query, while the pipeline nested in the source
# of the recursive CTE is still reading. Its threads must not use the state of the query after it is destroyed.
# Only MemorySanitizer can detect it.

DATA_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${DATA_DIR:?}"

# One row per granule, so that a block has one row and `sleepEachRow` sleeps once per block.
${CLICKHOUSE_LOCAL} --path "$DATA_DIR" --query "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
    INSERT INTO t SELECT number FROM numbers(20);"

# The first branch gives a row every 0.1 seconds, so the outer pipeline stops soon after the client fails.
# The second one is then still in its only read, and reports the progress of it at the end.
# `interactive_delay` is the time of the first packet that the client renders: the nested pipeline runs by then.
${CLICKHOUSE_LOCAL} --path "$DATA_DIR" --progress=err --query "
    WITH RECURSIVE r AS
    (
        SELECT x FROM
        (
            SELECT x FROM t PREWHERE NOT ignore(sleepEachRow(0.1))
            UNION ALL
            SELECT x FROM t PREWHERE NOT ignore(sleepEachRow(2)) WHERE x = 0
        )
        UNION ALL
        SELECT x FROM r WHERE x = 100
    )
    SELECT x FROM r
    SETTINGS max_block_size = 1, max_threads = 2, interactive_delay = 1000000" >/dev/null 2>/dev/full
echo "exit code: $?"

rm -rf "${DATA_DIR:?}"
