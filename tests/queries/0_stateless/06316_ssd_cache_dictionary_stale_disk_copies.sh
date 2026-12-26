#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ssd_cache` dictionary that reuses its cache file reads the blocks it is about to overwrite
# and drops the keys they hold from the index first. A key whose source has more than one row is
# written to the cache more than once, so the file keeps copies of it that the index no longer
# points at. Dropping such a stale copy must not drop the index entry of the live copy: that
# entry still points at a valid record in another block, and erasing it loses a cached value.
#
# Expected behaviour, the `ssd_cache` layout documentation in src/Dictionaries/registerCacheDictionaries.cpp
# ("Similar to `cache`, but stores data on SSD and index in RAM"): a cached key is answered from
# the cache, a key the cache evicted is answered from the source, and an absent key with the
# attribute default.
#
# Geometry: a 1600-byte value makes a 1628-byte record, so two of them fit in a 4096-byte block.
# The write buffer is one block and the file is two blocks of a single partition, so the cache
# wraps around after four records and every later flush reads back the block it replaces.
#
# Once the cache is filled the source rows are rewritten, so the last lookup tells a cache hit
# from a cache miss instead of hiding one behind the other: only the index can still produce an
# `old` value, a key that is no longer in the index refetches the rewritten `new` value. Keys 1,
# 2 and 3 are genuinely gone, the blocks holding their live copies were reused. Key 4 is the key
# whose stale first copy sat in the last reused block while its live second copy sat in the other
# block: it must still answer `old`, and it answers `new` as soon as erasing the stale copy takes
# the live index entry with it.

trap 'rm -f "${USER_FILES_PATH:?}/${CLICKHOUSE_DATABASE:?}_ssd_stale.bin"' EXIT

function get()
{
    for k in "$@"; do
        echo "SELECT splitByChar(':', dictGet('ssd_stale', 'v', toUInt64($k)))[1];"
    done
}

$CLICKHOUSE_CLIENT --query="
    CREATE TABLE ssd_stale_source (k UInt64, v String) ENGINE = TinyLog;

    -- Keys 1, 3 and 4 have two rows each with the same value, so one request writes them twice.
    INSERT INTO ssd_stale_source SELECT k, 'old' || leftPad(toString(k), 2, '0') || ':' || repeat('x', 1594)
    FROM (SELECT arrayJoin([1, 1, 2, 3, 3, 4, 4, 5, 6, 7, 8])::UInt64 AS k);

    CREATE DICTIONARY ssd_stale (k UInt64, v String DEFAULT '')
    PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'ssd_stale_source' DB '${CLICKHOUSE_DATABASE}'))
    LIFETIME(MIN 1000 MAX 1000)
    LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 8192 WRITE_BUFFER_SIZE 4096 MAX_PARTITIONS_COUNT 1
        PATH '$USER_FILES_PATH/${CLICKHOUSE_DATABASE}_ssd_stale'));

    -- One request per key, so the two rows of a duplicated key are written next to each other.
    $(get 1 2 3 4 5 6 7 8)

    -- Rewrite every source row: from here on an 'old' value can only come out of the cache.
    TRUNCATE TABLE ssd_stale_source;
    INSERT INTO ssd_stale_source SELECT k, 'new' || leftPad(toString(k), 2, '0') || ':' || repeat('x', 1594)
    FROM (SELECT arrayJoin([1, 2, 3, 4, 5, 6, 7, 8])::UInt64 AS k);

    -- One request for all keys, so every key is read from the index before a miss writes into it.
    SELECT k, splitByChar(':', dictGet('ssd_stale', 'v', k))[1]
    FROM (SELECT arrayJoin([1, 2, 3, 4, 5, 6, 7, 8])::UInt64 AS k) ORDER BY k;

    -- A key the source does not have is still answered with the default.
    SELECT dictHas('ssd_stale', toUInt64(99)), dictGet('ssd_stale', 'v', toUInt64(99)) = '';

    DROP DICTIONARY ssd_stale;
    DROP TABLE ssd_stale_source;
"
