#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
dir=$(mktemp -d "$CLICKHOUSE_TMP/ssd_cache.XXXXXX")
dir=$(cd "$dir" && pwd)
trap 'rm -rf "$dir"' EXIT
cd "$dir"

$CLICKHOUSE_LOCAL --path "$dir/data" --multiquery <<'SQL'
CREATE TABLE src (k String, v UInt64) ENGINE = Memory;
CREATE TABLE src_id (id UInt64, v UInt64) ENGINE = Memory;

CREATE DICTIONARY d_simple (id UInt64, v UInt64 DEFAULT 0) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'src_id')) LIFETIME(100000)
LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 16777216 WRITE_BUFFER_SIZE 1048576 PATH './ssd_simple'));

SELECT dictGet('d_simple', 'v', toUInt64(1)) FORMAT Null;
SELECT bytes_allocated >= 1048576 AND bytes_allocated < 16777216 FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_simple';

CREATE DICTIONARY d_short (k String, v UInt64 DEFAULT 0) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src')) LIFETIME(100000)
LAYOUT(COMPLEX_KEY_SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 16777216 WRITE_BUFFER_SIZE 1048576 PATH './ssd_short'));

CREATE DICTIONARY d_long (k String, v UInt64 DEFAULT 0) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src')) LIFETIME(100000)
LAYOUT(COMPLEX_KEY_SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 16777216 WRITE_BUFFER_SIZE 1048576 PATH './ssd_long'));

-- Cache the same number of missing keys, with different amounts of memory needed for the key copies.
SELECT sum(dictGet('d_short', 'v', tuple(leftPad(toString(number), 10, 'x')))) FROM numbers(2000) FORMAT Null;
SELECT sum(dictGet('d_long', 'v', tuple(leftPad(toString(number), 2048, 'x')))) FROM numbers(2000) FORMAT Null;

SELECT count() = 2, min(element_count) = 2000, max(bytes_allocated) < 16777216,
       maxIf(bytes_allocated, name = 'd_long') > maxIf(bytes_allocated, name = 'd_short') + 2000000
FROM system.dictionaries WHERE database = currentDatabase() AND name IN ('d_short', 'd_long');
SQL
