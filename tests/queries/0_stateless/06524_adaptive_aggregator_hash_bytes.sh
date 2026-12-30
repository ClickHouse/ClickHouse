#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Each key occurs once in the first input and twice in the second. Its records can have different
# counts in the byte after the stored hash, but the merge must restore the same hash for both.
# A record holds three hash bytes, a one-byte count, a one-byte length and the 20-byte key.
$CLICKHOUSE_LOCAL --query "
    SET max_threads = 1, max_block_size = 256, enable_adaptive_aggregator = 1;
    SET enable_packed_string_keys_in_aggregation = 1, collect_hash_table_stats_during_aggregation = 0;
    SET adaptive_aggregator_freeze_threshold = 32, adaptive_aggregator_disable_thaw = 1;
    SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

    SELECT count(), min(c), max(c) FROM
    (
        SELECT leftPad(toString(n), 20, '0') AS k, count() AS c
        FROM (SELECT number AS n FROM numbers(2048) UNION ALL SELECT intDiv(number, 2) AS n FROM numbers(4096))
        GROUP BY k
    );

    SELECT records > 0 AND bytes = records * 25 FROM
    (
        SELECT sumIf(value, event = 'AdaptiveAggregationStagedRecords') AS records,
            sumIf(value, event = 'AdaptiveAggregationStagedRecordBytes') AS bytes
        FROM system.events
    );"
