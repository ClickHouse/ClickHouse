#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs an object storage with the interface of S3

# The partitions of a kdb+ database in an object storage, as kdb+ keeps them: the directory of the database is local,
# with the lists of symbols and the file `par.txt`, and a line of `par.txt` is the URL of a segment.
# The tables are written to local files, the files of their partitions are put into the bucket of the tests,
# and what is read from there is compared with what is read from the local files.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

BUCKET="http://localhost:11111/test"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
SEGMENT="$BUCKET/$PREFIX/db"
USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The files of the columns of strings have `#` in their names, which is not a part of a path in a URL as it is.
function url_of_object()
{
    echo "$BUCKET/${1//#/%23}"
}

# Puts a local file into the bucket under a name. The bucket of the tests is written and read without credentials.
function put_object()
{
    ${CLICKHOUSE_CURL} --fail -X PUT --upload-file "$1" "$(url_of_object "$2")" > /dev/null
}

function delete_object()
{
    ${CLICKHOUSE_CURL} --fail -X DELETE "$(url_of_object "$1")" > /dev/null
}

OBJECTS=()

# Puts the files of a local directory into a directory of the bucket.
function put_directory()
{
    local file
    while IFS= read -r file
    do
        put_object "$1/$file" "$2/$file"
        OBJECTS+=("$2/$file")
    done < <(cd "$1" && find . -type f | sed 's|^\./||' | sort)
}

# The tables in local files: `trade` in four partitions, with symbols, numbers and strings, and `sorted` in one partition,
# compressed and with a key, whose columns are larger than what is asked from the storage at once.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/src', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') + intDiv(number, 20000) AS date, toLowCardinality('S' || toString(number % 7)) AS sym,
            number AS id, number / 4 AS price, toString(number) AS note
        FROM numbers(80000) ORDER BY number;

    CREATE TABLE src_sorted (date Date32, k Int64, v Int64) ENGINE = KDB('$DIR/src', 'sorted') PARTITION BY date ORDER BY k
        SETTINGS compression_method = 'lz4';
    INSERT INTO src_sorted SELECT '2024-01-02', number, cityHash64(number) % 1000000 FROM numbers(400000) ORDER BY number;
"

# Three partitions go to the bucket. The fourth one stays in a local directory, which is another segment of the database.
for partition in 2024.01.02 2024.01.03 2024.01.04
do
    put_directory "$DIR/src/$partition" "$PREFIX/db/$partition"
done
mkdir -p "$DIR/local_segment"
cp -r "$DIR/src/2024.01.05" "$DIR/local_segment/"
# Another segment of the bucket has the fourth partition, and the third one with other rows: a partition can be
# in several segments, and its rows are the rows of all of them.
put_directory "$DIR/src/2024.01.05" "$PREFIX/db2/2024.01.05"
put_directory "$DIR/src/2024.01.03" "$PREFIX/db2/2024.01.04"
# A partition of the bucket that does not have the table `trade`, before the other partitions, and one after them.
put_directory "$DIR/src/2024.01.02/sorted" "$PREFIX/db/2023.12.31/other"
put_directory "$DIR/src/2024.01.02/sorted" "$PREFIX/db/2024.01.09/other"

mkdir -p "$DIR/hdb" "$DIR/mixed" "$DIR/two"
cp "$DIR/src/sym" "$DIR/hdb/"
cp "$DIR/src/sym" "$DIR/mixed/"
cp "$DIR/src/sym" "$DIR/two/"
echo "$SEGMENT" > "$DIR/hdb/par.txt"
printf '%s\n%s\n' "$SEGMENT" "$DIR/local_segment" > "$DIR/mixed/par.txt"
printf '%s\n%s\n' "$SEGMENT" "$BUCKET/$PREFIX/db2" > "$DIR/two/par.txt"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A table whose partitions are in an object storage';
    DESCRIBE kdb('$DIR/hdb', 'trade') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT date, count(), sum(id), sum(price), sum(length(note)), uniqExact(sym) FROM kdb('$DIR/hdb', 'trade') GROUP BY date ORDER BY date;
    SELECT '--- The same partitions in the local files';
    SELECT date, count(), sum(id), sum(price), sum(length(note)), uniqExact(sym) FROM kdb('$DIR/src', 'trade')
        WHERE date < '2024-01-05' GROUP BY date ORDER BY date;

    SELECT '--- Conditions, PREWHERE, the order of the rows of one source';
    SELECT * FROM kdb('$DIR/hdb', 'trade') WHERE date = '2024-01-03' AND sym = 'S3' ORDER BY id LIMIT 3;
    SELECT count() FROM kdb('$DIR/hdb', 'trade');
    SELECT count() FROM kdb('$DIR/hdb', 'trade') WHERE date >= '2024-01-03';
    SELECT count(), sum(length(note)) FROM kdb('$DIR/hdb', 'trade') PREWHERE id % 1000 = 7;
    SELECT count(), sum(length(note)) FROM kdb('$DIR/hdb', 'trade') WHERE id % 1000 = 7 SETTINGS optimize_move_to_prewhere = 0;
    SELECT sum(id = rowNumberInAllBlocks()) FROM kdb('$DIR/hdb', 'trade') SETTINGS max_threads = 1;

    SELECT '--- A table of the engine';
    CREATE TABLE trade (date Date32, sym LowCardinality(String), id Int64, price Float64, note String)
        ENGINE = KDB('$DIR/hdb', 'trade') PARTITION BY date;
    SELECT count(), sum(id), uniqExact(note) FROM trade;
    SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'trade';

    SELECT '--- A compressed table with a key: its columns are read by pieces, and the rows of a key are searched for';
    SELECT count(), sum(k), sum(v) FROM kdb('$DIR/hdb', 'sorted');
    SELECT count(), sum(k), sum(v) FROM kdb('$DIR/src', 'sorted');
    SELECT k, v = cityHash64(k) % 1000000 FROM kdb('$DIR/hdb', 'sorted') WHERE k IN (0, 123456, 399999) ORDER BY k;
    SELECT count(), min(k), max(k) FROM kdb('$DIR/hdb', 'sorted') WHERE k BETWEEN 200000 AND 200009 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM kdb('$DIR/hdb', 'sorted') WHERE k BETWEEN 200000 AND 200009
        SETTINGS max_rows_to_read = 20000, use_kdb_sort_order = 0; -- { serverError TOO_MANY_ROWS }

    SELECT '--- A partition of the storage without the table is passed by, and a table that only an old partition has is found';
    SELECT count(), sum(k) FROM kdb('$DIR/hdb', 'other') WHERE date < '2024-01-01';
    SELECT date, count() FROM kdb('$DIR/hdb', 'other') GROUP BY date ORDER BY date;
    SELECT count() FROM kdb('$DIR/hdb', 'nothing'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

    SELECT '--- A database with a segment in the storage and a segment in a local directory';
    SELECT date, count(), sum(id), uniqExact(sym) FROM kdb('$DIR/mixed', 'trade') GROUP BY date ORDER BY date;
    SELECT count(), sum(id), sum(price), sum(length(note)) FROM kdb('$DIR/mixed', 'trade');
    SELECT count(), sum(id), sum(price), sum(length(note)) FROM kdb('$DIR/src', 'trade');

    SELECT '--- A database with two segments in the storage';
    SELECT date, count(), sum(id), uniqExact(sym) FROM kdb('$DIR/two', 'trade') GROUP BY date ORDER BY date;
    SELECT count(), sum(id) FROM kdb('$DIR/two', 'trade') WHERE date >= '2024-01-04';

    SELECT '--- The partitions of the storage are only read';
    INSERT INTO trade VALUES ('2024-01-02', 'S0', 1, 1, 'x'); -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/hdb', 'trade') PARTITION BY date
        SELECT toDate32('2024-02-01') AS date, toLowCardinality('S0') AS sym, 1 AS id, 1.0 AS price, 'x' AS note; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/mixed', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-05') AS date, toLowCardinality('S0') AS sym, 1 AS id, 1.0 AS price, 'x' AS note; -- { serverError NOT_IMPLEMENTED }
    -- A table that the database does not have is not created either: nothing could write it.
    CREATE TABLE never_written (x Int64) ENGINE = KDB('$DIR/hdb', 'nothing'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE never_written (x Int64) AS kdb('$DIR/hdb', 'nothing'); -- { serverError NOT_IMPLEMENTED }
    SELECT count() FROM trade;
"

# What a line of `par.txt` can be.
function check_segment()
{
    mkdir -p "$DIR/segment_$1"
    printf '%s\n' "${@:2}" > "$DIR/segment_$1/par.txt"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT count() FROM kdb('$DIR/segment_$1', 'trade')" 2>&1 | grep -o -E "^[0-9]+$|\([A-Z_]+\)" | tail -n 1
}

echo "--- The schemes of the URL of a segment"
check_segment same "$SEGMENT/"
check_segment twice "$SEGMENT" "$SEGMENT/"
# The same place of the storage, told in another way: the case of the scheme, a character of the path that is encoded.
check_segment twice_with_another_scheme "$SEGMENT" "${SEGMENT/#http/HTTP}"
check_segment twice_with_encoded_path "$SEGMENT" "${SEGMENT%/db}/d%62"
# The storage under another name of its host: the URLs do not tell that it is one place, and the files of a partition do.
check_segment twice_with_another_host "$SEGMENT" "${SEGMENT/localhost/127.0.0.1}"
check_segment azure_of_kdb "ms://container/db"
check_segment azure "az://account.blob.core.windows.net/container/db"
check_segment hdfs "hdfs://host:9000/db"
check_segment file "file://$DIR/local_segment"
check_segment unknown "ftp://host/db"
# A segment is a scheme, a bucket or the host of an endpoint, and a path, and nothing else.
check_segment with_user "${SEGMENT/:\/\//://user:password_of_segment@}"
check_segment with_query "$SEGMENT?X-Amz-Signature=signature_of_segment"
check_segment with_fragment "$SEGMENT#fragment"

# What is secret in a URL is not shown, whatever the URL is refused for.
mkdir -p "$DIR/segment_secret"
echo "ftp://user:password_of_segment@host/db?X-Amz-Signature=signature_of_segment" > "$DIR/segment_secret/par.txt"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "SELECT count() FROM kdb('$DIR/segment_secret', 'trade')" 2>&1 | grep -c -E "password_of_segment|signature_of_segment"

# A query reads a segment in the storage with its own rights: `par.txt` can be written by everyone who can write to the directory.
function as_user()
{
    $CLICKHOUSE_CLIENT --user "$USER" --enable_kdb 1 -q "$1" 2>&1 | grep -o -E "^[0-9]+$|necessary to have the grant [A-Z ]+ ON [A-Z0-9]+|\([A-Z_]+\)$" | head -n 1
}

echo "--- The grants"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $USER;
    CREATE USER $USER;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO $USER;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $USER;
    GRANT READ ON FILE TO $USER"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"
as_user "SELECT count() FROM ${CLICKHOUSE_DATABASE}.trade"
as_user "SELECT count() FROM kdb('$DIR/src', 'trade')"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/another_${PREFIX}/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/${PREFIX}/db/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"
as_user "SELECT count() FROM ${CLICKHOUSE_DATABASE}.trade"
as_user "SELECT count() FROM kdb('$DIR/mixed', 'trade')"
# A query needs the grant for every segment in the storage, also when the partitions that it reads are in one of them:
# the partitions of a table are found by listing all segments.
as_user "SELECT count() FROM kdb('$DIR/two', 'trade') WHERE date = '2024-01-02'"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/${PREFIX}/db2/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/two', 'trade') WHERE date = '2024-01-02'"
as_user "SELECT count() FROM kdb('$DIR/two', 'trade')"

$CLICKHOUSE_CLIENT -q "DROP USER $USER"
for object in "${OBJECTS[@]}"
do
    delete_object "$object"
done
rm -rf "$DIR"
