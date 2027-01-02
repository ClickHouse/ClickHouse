#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

dir=$(mktemp -d "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.XXXXXX")
trap 'rm -rf "$dir"' EXIT

# Fill two adjacent granules separately so the cache merges them into one stripe with its own
# `LowCardinality` dictionary. Reading a slice of the stripe should only copy the indexes.
# The values are short enough for the column to keep the stripes of the part (see
# `ColumnsCacheStripes::forColumn`): a dictionary of 24 MiB per granule would cut it into stripes of one granule.
$CLICKHOUSE_LOCAL --path "$dir" --max_threads 1 --use_columns_cache 1 --use_query_condition_cache 0 -q "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t (x UInt64, s LowCardinality(String)) ENGINE = MergeTree ORDER BY x
        SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    INSERT INTO db.t SELECT number, concat(leftPad(toString(number % 4096), 4, '0'), repeat('x', 1900)) FROM numbers(16384);

    SELECT sum(length(s)) FROM db.t WHERE x < 8192 FORMAT Null;
    SELECT count(), sum(rows) FROM system.columns_cache WHERE table = 't' AND column = 's';
    SELECT sum(length(s)) FROM db.t WHERE x >= 8192 FORMAT Null;
    SELECT count(), sum(rows) FROM system.columns_cache WHERE table = 't' AND column = 's';

    -- The dictionary alone takes 8 MiB.
    SELECT sum(length(s)) FROM db.t SETTINGS max_block_size = 512, max_memory_usage = '6Mi', max_untracked_memory = 65536;
" -- --columns_cache_size=268435456
