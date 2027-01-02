#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query that reaches its memory limit while it stores tags must only fail with MEMORY_LIMIT_EXCEEDED.
# Every limit stops the query at a different allocation.
for limit in $(seq 800000 200000 6000000)
do
    echo "
        SELECT count() FROM
        (
            SELECT timeSeriesIdToTags(timeSeriesStoreTags(id, [], 'a', toString(id))) AS tags
            FROM (SELECT number % 128 + 128 * intDiv(number, 128 * 8) AS id FROM numbers_mt(131072))
        )
        WHERE NOT ignore(tags)
        FORMAT Null
        SETTINGS max_threads = 8, max_block_size = 128, max_untracked_memory = 0, max_memory_usage = $limit;"
done | $CLICKHOUSE_CLIENT --ignore-error 2>&1 | grep -oE 'Code: [0-9]+' | sort -u
