#!/usr/bin/env bash
# `SYSTEM CLEAR QUERY CACHE TAG` has to decide for every single entry of the query cache on disk (setting
# `query_cache_on_disk_cache_name`) whether it may remove it. Expected behaviour, from
# docs/concepts/features/performance/caches/query-cache.mdx, section "Query cache on disk": the statement removes
# the entries with the given tag, "corrupt entries and entries of an incompatible format are removed regardless of
# their tag", and "if the filesystem cache has already evicted the beginning of an entry, the remainder of the entry
# is left in place ... but it is never served". A filesystem cache which is not initialized cannot be cleared at all,
# so the statement reports that instead of pretending success (see the comments in `QueryResultCacheOnDisk::clear`).
# One filesystem cache per case holds exactly one entry, so that every entry can be damaged on its own. Separate
# `clickhouse-local` processes share the cache directories, so that the entries are read back from disk and can be
# damaged in between, as in 05024_query_cache_on_disk_corruption and 05153_query_cache_on_disk_corrupt_header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TMP_DIR}"
mkdir -p "${TMP_DIR}"
trap 'rm -rf "${TMP_DIR}"' EXIT

echo "-- A filesystem cache which is not initialized cannot be cleared"
# A key directory which is not empty and not named like a cache key makes the metadata load of the filesystem cache
# throw, so the cache stays uninitialized; `load_metadata_asynchronously` keeps the process itself alive. Only the
# error code is checked, not the message.
mkdir -p "${TMP_DIR}/uninitialized/abc/not_a_cache_key"
echo 'x' > "${TMP_DIR}/uninitialized/abc/not_a_cache_key/0_2"
cat > "${TMP_DIR}/uninitialized.yaml" <<EOF_UNINITIALIZED
filesystem_caches:
    uninitialized:
        path: '${TMP_DIR}/uninitialized/'
        max_size: '100M'
        load_metadata_asynchronously: 1
EOF_UNINITIALIZED
${CLICKHOUSE_LOCAL} --config-file "${TMP_DIR}/uninitialized.yaml" --query \
    "SET query_cache_on_disk_cache_name = 'uninitialized'; SYSTEM CLEAR QUERY CACHE;" 2>&1 | grep -o 'NOT_INITIALIZED'

# One filesystem cache per case. `no_header` and `no_body` cut the entry into 32-byte file segments, so that a single
# segment can be dropped the way the filesystem cache evicts one, which leaves the rest of the entry behind.
CONFIG_FILE="${TMP_DIR}/caches.yaml"
cat > "${CONFIG_FILE}" <<EOF_CACHES
filesystem_caches:
    intact:
        path: '${TMP_DIR}/intact/'
        max_size: '100M'
    not_an_entry:
        path: '${TMP_DIR}/not_an_entry/'
        max_size: '100M'
    old_format:
        path: '${TMP_DIR}/old_format/'
        max_size: '100M'
    corrupt:
        path: '${TMP_DIR}/corrupt/'
        max_size: '100M'
    no_header:
        path: '${TMP_DIR}/no_header/'
        max_size: '100M'
        max_file_segment_size: 32
        boundary_alignment: 32
    no_body:
        path: '${TMP_DIR}/no_body/'
        max_size: '100M'
        max_file_segment_size: 32
        boundary_alignment: 32
EOF_CACHES

CACHES="intact not_an_entry old_format corrupt no_header no_body"
WRITE="use_query_cache = 1, query_cache_tag = 'keep', enable_writes_to_query_cache_on_disk = 1, enable_reads_from_query_cache_on_disk = 0"
READ="use_query_cache = 1, query_cache_tag = 'keep', enable_writes_to_query_cache_on_disk = 0, enable_reads_from_query_cache_on_disk = 1"

# One entry per filesystem cache, all of them with tag 'keep'.
write_queries=""
for name in ${CACHES}; do
    write_queries="${write_queries} SELECT '${name}' SETTINGS ${WRITE}, query_cache_on_disk_cache_name = '${name}' FORMAT Null;"
done
${CLICKHOUSE_LOCAL} --config-file "${CONFIG_FILE}" --query "${write_queries}"

# The fixed header of an entry is 64 bytes: magic[8], format version (UInt32) at offset 8, protocol revision at 12,
# total size at 16, created_at at 24, expires_at at 32, the server build fingerprint at 40, the checksum at 48.
damage_entry() # $1 = cache name, $2 = offset of the replaced bytes, $3 = the replacement bytes
{
    find "${TMP_DIR}/$1" -type f -name '0_*' | while read -r file
    do
        printf '%b' "$3" | dd of="${file}" bs=1 seek="$2" conv=notrunc status=none
    done
}
damage_entry not_an_entry 0 'notmagic'  # no longer starts with the magic of the query cache on disk
damage_entry old_format 8 '\x07'        # format version 7, which this server cannot read
damage_entry corrupt 64 '\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff' # breaks the checksum
rm -f "${TMP_DIR}"/no_header/*/*/32_*   # the second half of the fixed header is gone
rm -f "${TMP_DIR}"/no_body/*/*/64_*     # the fixed header is complete, a part of the body is gone

# Every entry carries tag 'keep', so the tag of the statement matches none of them.
clear_queries=""
for name in ${CACHES}; do
    clear_queries="${clear_queries} SET query_cache_on_disk_cache_name = '${name}'; SYSTEM CLEAR QUERY CACHE TAG 'other';"
done
${CLICKHOUSE_LOCAL} --config-file "${CONFIG_FILE}" --query "${clear_queries}"

echo "-- Entries left in each filesystem cache, and how many of them are still served"
read_queries=""
for name in ${CACHES}; do
    read_queries="${read_queries} SELECT '${name}' SETTINGS ${READ}, query_cache_on_disk_cache_name = '${name}' FORMAT Null;"
done
# The surviving entries are counted before the reads: reading an entry back drops it when it cannot be served.
${CLICKHOUSE_LOCAL} --config-file "${CONFIG_FILE}" --query "
    SELECT name, sum(entries) FROM (
        SELECT arrayJoin(splitByChar(' ', '${CACHES}')) AS name, 0 AS entries
        UNION ALL
        SELECT cache_name AS name, uniqExact(key) AS entries FROM system.filesystem_cache GROUP BY cache_name)
    GROUP BY name ORDER BY name;
    ${read_queries}
    SELECT 'served', sum(value) FROM system.events WHERE event = 'QueryCacheOnDiskHits';"
