#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs an object storage with the interface of S3

# The files of a segment of a kdb+ database in an object storage are read as the table engines of object storages read
# their files: through the filesystem cache that the query names, and through the userspace page cache. The tables are
# read twice with each of the caches: the second time nothing of their files is asked from the storage.
#
# What a first read finds in a cache besides what it has put there itself is not checked.
#
# The tables have what is read in different ways: files that are brought whole by one request, a compressed file,
# whose description is at its end, and a file of more than 8 MiB, which every reader brings by pieces of its own.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

BUCKET="http://localhost:11111/test"
# The name is another one in every run of the test, so a cache has nothing of these files before the first read.
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME:?}_$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")"
RUN="${PREFIX}"

OBJECTS=()

# The files of the columns of strings have `#` in their names, which is not a part of a path in a URL as it is.
function url_of_object()
{
    echo "$BUCKET/${1//#/%23}"
}

# Puts the files of a local directory into a directory of the bucket. The bucket of the tests is written without credentials.
function put_directory()
{
    local file
    while IFS= read -r file
    do
        ${CLICKHOUSE_CURL} --fail -X PUT --upload-file "$1/$file" "$(url_of_object "$2/$file")" > /dev/null
        OBJECTS+=("$2/$file")
    done < <(cd "$1" && find . -type f | sed 's|^\./||' | sort)
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/src', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') + intDiv(number, 1000) AS date, toLowCardinality('S' || toString(number % 5)) AS sym,
            number AS id, toString(number) AS note
        FROM numbers(3000) ORDER BY number;

    CREATE TABLE src_packed (date Date32, k Int64, v Int64) ENGINE = KDB('$DIR/src', 'packed') PARTITION BY date ORDER BY k
        SETTINGS compression_method = 'lz4';
    INSERT INTO src_packed SELECT '2024-01-02', number, cityHash64(number) % 1000 FROM numbers(100000) ORDER BY number;

    INSERT INTO FUNCTION kdb('$DIR/src', 'wide') PARTITION BY date
        SELECT toDate32('2024-01-02') AS date, number AS x FROM numbers(1100000);
"

for partition in 2024.01.02 2024.01.03 2024.01.04
do
    put_directory "$DIR/src/$partition" "$PREFIX/db/$partition"
done
mkdir -p "$DIR/hdb"
cp "$DIR/src/sym" "$DIR/hdb/"
echo "$BUCKET/$PREFIX/db" > "$DIR/hdb/par.txt"

# The queries that read the three tables of a database, with the name of the read in their `log_comment`.
# $1: the directory of the database, $2: the name of the read, $3: the settings.
function queries_of_read()
{
    echo "
        SELECT count(), sum(id), sum(length(note)), uniqExact(sym) FROM kdb('$1', 'trade') SETTINGS $3, log_comment = '${RUN}_$2';
        SELECT count(), sum(k), sum(v) FROM kdb('$1', 'packed') SETTINGS $3, log_comment = '${RUN}_$2';
        SELECT count(), sum(x) FROM kdb('$1', 'wide') SETTINGS $3, log_comment = '${RUN}_$2';"
}

echo "--- The tables in the local files"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "$(queries_of_read "$DIR/src" local "max_threads = 4")"

# The reads go through the distributed cache by default where it is enabled, and this is about the caches of the server.
# The settings of the caches are told by the queries: the test is run with random settings.
FILESYSTEM_CACHE="filesystem_cache_name = 'cache_for_readbigat', enable_filesystem_cache = 1,
    read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0, use_page_cache_for_object_storage = 0,
    table_engine_read_through_distributed_cache = 0, s3_validate_etag_on_read = 1, enable_parallel_replicas = 0"

echo "--- The filesystem cache: the first read"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "$(queries_of_read "$DIR/hdb" filesystem_cache_cold "$FILESYSTEM_CACHE")"
echo "--- The filesystem cache: the second read"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "$(queries_of_read "$DIR/hdb" filesystem_cache_warm "$FILESYSTEM_CACHE")"

# What the six queries did is in the log after it is flushed. It is waited for, not longer than for a minute.
for _ in {1..120}
do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    QUERIES_IN_LOG=$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
            AND log_comment IN ('${RUN}_filesystem_cache_cold', '${RUN}_filesystem_cache_warm')")
    [ "$QUERIES_IN_LOG" == 6 ] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "
    SELECT replaceOne(log_comment, '${RUN}_', '') AS name, count() AS queries,
        sum(ProfileEvents['S3GetObject']) > 0 AS files_are_asked_from_the_storage,
        sum(ProfileEvents['CachedReadBufferCacheWriteBytes']) > 0 AS cache_is_written,
        if(name LIKE '%warm', sum(ProfileEvents['CachedReadBufferReadFromCacheBytes']) > 0, NULL) AS cache_is_read
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
        AND log_comment IN ('${RUN}_filesystem_cache_cold', '${RUN}_filesystem_cache_warm')
    GROUP BY name ORDER BY name
    FORMAT TSVWithNames"

# The server of the tests has no userspace page cache, so a `clickhouse-local` of its own with one reads the tables:
# both reads are of one process, because the cache is in its memory.
WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_page_cache"
rm -rf "$WORK"
mkdir -p "$WORK"
cat > "$WORK/config.yaml" <<EOF
page_cache_max_size: 268435456
query_log:
    database: system
    table: query_log
EOF
PAGE_CACHE="use_page_cache_for_object_storage = 1, enable_filesystem_cache = 0,
    table_engine_read_through_distributed_cache = 0, s3_validate_etag_on_read = 1"

${CLICKHOUSE_LOCAL} --path "$WORK/db" --config-file "$WORK/config.yaml" --log_queries 1 --enable_kdb 1 -q "
    SELECT '--- The userspace page cache: the first read';
    $(queries_of_read "$DIR/hdb" page_cache_cold "$PAGE_CACHE")
    SELECT '--- The userspace page cache: the second read';
    $(queries_of_read "$DIR/hdb" page_cache_warm "$PAGE_CACHE")
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${RUN}_', '') AS name, count() AS queries,
        sum(ProfileEvents['S3GetObject']) > 0 AS files_are_asked_from_the_storage,
        sum(ProfileEvents['PageCacheMisses']) > 0 AS cache_is_missed,
        if(name LIKE '%warm', sum(ProfileEvents['PageCacheHits']) > 0, NULL) AS cache_is_hit
    FROM system.query_log
    WHERE type = 'QueryFinish' AND log_comment IN ('${RUN}_page_cache_cold', '${RUN}_page_cache_warm')
    GROUP BY name ORDER BY name
    FORMAT TSVWithNames"

rm -rf "$WORK"
for object in "${OBJECTS[@]}"
do
    ${CLICKHOUSE_CURL} --fail -X DELETE "$(url_of_object "$object")" > /dev/null
done
# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE src_packed;
"

rm -rf "$DIR"
