#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# --align_column_types aligns type tokens in CREATE TABLE column lists
echo "CREATE TABLE t (id UInt64, customer_booking_number String, amount Decimal(18, 2), has_flag Bool, created_at DateTime) ENGINE = MergeTree ORDER BY id;" | $CLICKHOUSE_FORMAT --align_column_types

# Mix of short and long names, with defaults, codecs, comments and an index
echo "CREATE TABLE metrics (ts DateTime DEFAULT now(), count UInt64 CODEC(ZSTD), ratio Float64 COMMENT 'r', name String, INDEX idx name TYPE bloom_filter) ENGINE = MergeTree ORDER BY ts;" | $CLICKHOUSE_FORMAT --align_column_types

# Names with escaped characters and multi-byte UTF-8 characters are aligned by their display width
echo "CREATE TABLE u (\`a\\\`b\` UInt8, \`название\` String, \`x\` Int32) ENGINE = Memory;" | $CLICKHOUSE_FORMAT --align_column_types

# Nested types are not affected
echo "CREATE TABLE n (k UInt8, tuple_column Tuple(a UInt8, long_element_name String)) ENGINE = Memory;" | $CLICKHOUSE_FORMAT --align_column_types

# The option has no effect in one-line mode
echo "CREATE TABLE t (id UInt64, customer_booking_number String) ENGINE = MergeTree ORDER BY id;" | $CLICKHOUSE_FORMAT --align_column_types --oneline

# Without the option the output is unchanged (single space between name and type)
echo "CREATE TABLE t (id UInt64, customer_booking_number String) ENGINE = MergeTree ORDER BY id;" | $CLICKHOUSE_FORMAT
