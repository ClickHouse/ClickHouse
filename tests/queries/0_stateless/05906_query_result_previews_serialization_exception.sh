#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The serialization of a `PreviewData` packet can throw after a part of the packet is already in the
# output buffer: `NativeWriter` materializes constant columns, and here the constant string of the
# first preview (1000 rows) takes about 1 GiB, which exceeds the memory limit. The unfinished packet
# must be removed from the buffer, so that the client receives the exception instead of reading the
# `Exception` packet as a continuation of the preview.
# The final result is empty, so only a preview can run into the limit.

${CLICKHOUSE_CLIENT} --query "
    SELECT repeat('x', 1000000), c
    FROM
    (
        SELECT number % 1000 AS k, count() AS c
        FROM numbers(10000000)
        GROUP BY k
        HAVING c < 1000
    )
    SETTINGS max_threads = 1, max_block_size = 65536,
        group_by_two_level_threshold = 0,
        group_by_two_level_threshold_bytes = 0,
        query_result_previews = 1,
        query_result_previews_min_interval_ms = 0,
        max_memory_usage = 268435456" 2>&1 | grep -o -m1 -E 'MEMORY_LIMIT_EXCEEDED|INCORRECT_DATA|UNKNOWN_PACKET_FROM_SERVER|ATTEMPT_TO_READ_AFTER_EOF|CANNOT_READ_ALL_DATA|UNEXPECTED_PACKET_FROM_SERVER'
