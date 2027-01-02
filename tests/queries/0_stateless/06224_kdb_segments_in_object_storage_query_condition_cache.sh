#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: needs an object storage with the interface of S3
# Tag no-parallel: relies on the entries of the instance-wide query condition cache, which other tests clear.

# The query condition cache for the partitions of a kdb+ database in an object storage. An entry is about a file
# as the storage tells its tag, so a file that is replaced in the storage has other entries, and a partition
# that the cache tells to have no rows for a condition is not read.
# What a query reads is told by `max_rows_to_read`: the rows of the granules that are skipped are not read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

BUCKET="http://localhost:11111/test"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME:?}"

OBJECTS=()

# Puts the files of a local directory into a directory of the bucket. The bucket of the tests is written without credentials.
function put_directory()
{
    local file
    while IFS= read -r file
    do
        ${CLICKHOUSE_CURL} --fail -X PUT --upload-file "$1/$file" "$BUCKET/$2/$file" > /dev/null
        OBJECTS+=("$2/$file")
    done < <(cd "$1" && find . -type f | sed 's|^\./||' | sort)
}

CLIENT="$CLICKHOUSE_CLIENT --enable_kdb 1 --use_query_condition_cache 1 --optimize_move_to_prewhere 1"

# Three partitions of 20000 rows. `id` is the number of a row of the table, and `x` is the number of a row in its partition.
$CLIENT -q "
    INSERT INTO FUNCTION kdb('$DIR/src', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') + intDiv(number, 20000) AS date, number AS id, number % 20000 AS x
        FROM numbers(60000) ORDER BY number"

for partition in 2024.01.02 2024.01.03 2024.01.04
do
    put_directory "$DIR/src/$partition" "$PREFIX/db/$partition"
done
mkdir -p "$DIR/hdb"
echo "$BUCKET/$PREFIX/db" > "$DIR/hdb/par.txt"

$CLIENT -q "
    SELECT '--- The second query reads the granule that has rows for the condition';
    SELECT count(), min(date), max(date) FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009;
    SELECT count(), min(date), max(date) FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009 SETTINGS max_rows_to_read = 2000;
    SELECT count() FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009
        SETTINGS max_rows_to_read = 2000, use_query_condition_cache = 0; -- { serverError TOO_MANY_ROWS }
"

# The file of `id` in the second partition is replaced by a file of the same size with other values: the ones of `x`.
${CLICKHOUSE_CURL} --fail -X PUT --upload-file "$DIR/src/2024.01.03/trade/x" "$BUCKET/$PREFIX/db/2024.01.03/trade/id" > /dev/null

$CLIENT -q "
    SELECT '--- A file is replaced in the storage: its partition is read again, and the other ones are not';
    SELECT count() FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009 SETTINGS max_rows_to_read = 2000; -- { serverError TOO_MANY_ROWS }
    SELECT count() FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009 SETTINGS max_rows_to_read = 20000;
    SELECT count() FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009 SETTINGS max_rows_to_read = 1;
    SELECT count() FROM kdb('$DIR/hdb', 'trade') PREWHERE id BETWEEN 30000 AND 30009 SETTINGS use_query_condition_cache = 0;
"

for object in "${OBJECTS[@]}"
do
    ${CLICKHOUSE_CURL} --fail -X DELETE "$BUCKET/$object" > /dev/null
done

rm -rf "$DIR"
