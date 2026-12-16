#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds; the test also writes to Minio

# The parsed footer of a Vortex file is cached under the path and the version of the file: the first read of a file is
# a miss and the next one a hit, and after the file is rewritten in place a read is a miss again and returns the new
# rows. A local file modified in the last seconds, whose version does not identify its content yet, a file that comes
# whole with the read of its footer, a file read through decompression, an object read without the check of its ETag,
# and a read with `use_vortex_metadata_cache` = 0 do not use the cache.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_DATABASE}_06070.vortex"
DATA_FILE="${USER_FILES_PATH:?}/${FILE}"
SMALL_FILE="${CLICKHOUSE_DATABASE}_06070_small.vortex"
SMALL_DATA_FILE="${USER_FILES_PATH:?}/${SMALL_FILE}"
GZ_FILE="${CLICKHOUSE_DATABASE}_06070.vortex.gz"
GZ_DATA_FILE="${USER_FILES_PATH:?}/${GZ_FILE}"
S3="s3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_06070.vortex', 'test', 'testtest', 'Vortex')"
trap 'rm -f "$DATA_FILE" "$SMALL_DATA_FILE" "$GZ_DATA_FILE"' EXIT

# The hashes do not compress, so the file is well over the 64 KiB that Vortex reads to find its footer.
rows() {
    echo "SELECT number + $1 AS x, cityHash64(number + $1) AS h FROM numbers($2)"
}

write_file() {
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$1') $(rows "$2" "$3") SETTINGS engine_file_truncate_on_insert = 1"
}

write_s3() {
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION ${S3} $(rows "$1" 20000) SETTINGS s3_truncate_on_insert = 1"
}

query() {
    ${CLICKHOUSE_CLIENT} --log_comment "06070-$1" --query "SELECT '$1', count(), sum(x), min(x), max(x) FROM $2 $3"
}

write_file "$FILE" 0 20000
# A modification time far in the past: the version of the file identifies its content.
touch -m -d '2020-01-01 00:00:01' "$DATA_FILE"
gzip -c "$DATA_FILE" > "$GZ_DATA_FILE"
touch -m -d '2020-01-01 00:00:01' "$GZ_DATA_FILE"
echo "larger than 64 KiB: $(( $(stat -c %s "$DATA_FILE") > 65536 ))"
query first "file('${FILE}')"
query again "file('${FILE}')"
query disabled "file('${FILE}')" 'SETTINGS use_vortex_metadata_cache = 0'

write_file "$FILE" 1000 20000
touch -m -d '2020-01-01 00:00:02' "$DATA_FILE"
query rewritten "file('${FILE}')"
query rewritten-again "file('${FILE}')"

write_file "$FILE" 2000 20000
# Modified in the last seconds, as far as the server can tell.
touch -m -d 'now + 1 hour' "$DATA_FILE"
query fresh "file('${FILE}')"

write_file "$SMALL_FILE" 0 100
touch -m -d '2020-01-01 00:00:01' "$SMALL_DATA_FILE"
query small "file('${SMALL_FILE}')"
query small-again "file('${SMALL_FILE}')"

query gzip "file('${GZ_FILE}')"
query gzip-again "file('${GZ_FILE}')"
# The bytes of the compressed file are not a Vortex file, whatever was read from them through decompression.
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM file('${GZ_FILE}', 'Vortex', 'x UInt64, h UInt64', 'none') SETTINGS use_cache_for_count_from_files = 0
" 2>&1 | grep -o -m 1 'INCORRECT_DATA'

write_s3 0
query s3 "${S3}"
query s3-again "${S3}"
# A read that does not check the ETag can get the bytes of another version of the object.
query s3-unpinned "${S3}" 'SETTINGS s3_validate_etag_on_read = 0'
write_s3 3000
query s3-rewritten "${S3}"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
# With parallel replicas the replicas read the S3 file, so the events are in their queries and not in the initial one.
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(any(log_comment), '06070-', ''), sum(ProfileEvents['VortexMetadataCacheHits']), sum(ProfileEvents['VortexMetadataCacheMisses'])
    FROM system.query_log
    WHERE type = 'QueryFinish' AND initial_query_id IN (
        SELECT query_id FROM system.query_log WHERE current_database = currentDatabase() AND log_comment LIKE '06070-%')
    GROUP BY initial_query_id
    ORDER BY min(event_time_microseconds)"
