#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

dir=$(mktemp -d "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.XXXXXX")
trap 'rm -rf "$dir"' EXIT

# `SLRU` can protect the whole cache, but an empty cache still has room for both stripes.
$CLICKHOUSE_LOCAL --path "$dir" --max_threads 1 --use_columns_cache 1 -q "
    CREATE DATABASE db ENGINE = Atomic;
    CREATE TABLE db.t (x UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
    INSERT INTO db.t SELECT number FROM numbers(100000);
    SELECT sum(cityHash64(x)) FROM db.t FORMAT Null;
    SELECT count(), sum(rows) FROM system.columns_cache WHERE database = 'db' AND table = 't';
    SELECT sum(cityHash64(x)) FROM db.t FORMAT Null;
    SELECT sum(value) > 0 FROM system.events WHERE event = 'ColumnsCacheHits';
" -- --columns_cache_policy=SLRU --columns_cache_size=16777216 --columns_cache_size_ratio=1
