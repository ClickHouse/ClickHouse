#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: needs an object storage with the interface of S3
# Tag no-replicated-database: without enable_read_write_grants, replicated access storage drops grant filters

# A query reads a segment of a kdb+ database in an object storage with its own rights: `par.txt` can be written by everyone
# who can write to the directory of the database. So it needs the grant to read from the source `S3` for the URL
# of the segment, also for a `KDB` table that another user created, and for every segment of the database in a storage,
# whatever partitions it reads: the partitions of a table are found by listing all segments.
# A query that creates a `KDB` table looks at the files as well, so it needs the grant too: without it, neither the columns
# of the table in the segment nor what is wrong with the columns of the query is told.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

BUCKET="http://localhost:11111/test"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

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

# A table of three partitions in local files. Two of them go to one segment of the bucket, and the third one
# to another segment of the bucket and to a local segment.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/src', 'trade') PARTITION BY date
        SELECT toDate32('2024-01-02') + intDiv(number, 100) AS date, number AS id FROM numbers(300) ORDER BY number"

put_directory "$DIR/src/2024.01.02" "$PREFIX/db/2024.01.02"
put_directory "$DIR/src/2024.01.03" "$PREFIX/db/2024.01.03"
put_directory "$DIR/src/2024.01.04" "$PREFIX/db2/2024.01.04"
mkdir -p "$DIR/local_segment" "$DIR/hdb" "$DIR/mixed" "$DIR/two"
cp -r "$DIR/src/2024.01.04" "$DIR/local_segment/"
echo "$BUCKET/$PREFIX/db" > "$DIR/hdb/par.txt"
printf '%s\n%s\n' "$BUCKET/$PREFIX/db" "$DIR/local_segment" > "$DIR/mixed/par.txt"
printf '%s\n%s\n' "$BUCKET/$PREFIX/db" "$BUCKET/$PREFIX/db2" > "$DIR/two/par.txt"

function as_user()
{
    $CLICKHOUSE_CLIENT --user "$USER" --enable_kdb 1 -q "$1" 2>&1 | grep -o -E "^[0-9]+$|necessary to have the grant [A-Z ]+ ON [A-Z0-9]+|\([A-Z_]+\)$" | head -n 1
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE trade (date Date32, id Int64) ENGINE = KDB('$DIR/hdb', 'trade') PARTITION BY date;
    SELECT count() FROM trade;
    DROP USER IF EXISTS $USER;
    CREATE USER $USER;
    GRANT SELECT, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $USER;
    GRANT TABLE ENGINE ON KDB TO $USER;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $USER;
    GRANT READ ON FILE TO $USER"

echo "--- Without the grant for the storage: the segment is not read, by the table function and through a table"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"
as_user "SELECT count() FROM ${CLICKHOUSE_DATABASE}.trade"
as_user "SELECT count() FROM kdb('$DIR/src', 'trade')"

echo "--- Without the grant for the storage: a table is not created, with the columns of the files or with the ones of the query"
as_user "CREATE TABLE ${CLICKHOUSE_DATABASE}.inferred ENGINE = KDB('$DIR/hdb', 'trade')"
as_user "CREATE TABLE ${CLICKHOUSE_DATABASE}.declared (missing Int64) ENGINE = KDB('$DIR/hdb', 'trade')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('inferred', 'declared')"

echo "--- With the grant for another place of the bucket"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/another_${PREFIX}/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"

echo "--- With the grant for the segment"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/${PREFIX}/db/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/hdb', 'trade')"
as_user "SELECT count() FROM ${CLICKHOUSE_DATABASE}.trade"
as_user "SELECT count() FROM kdb('$DIR/mixed', 'trade')"

echo "--- With the grant for the segment: the table is created, and what is wrong with the columns of a query is told"
as_user "CREATE TABLE ${CLICKHOUSE_DATABASE}.inferred ENGINE = KDB('$DIR/hdb', 'trade')"
as_user "SELECT count() FROM ${CLICKHOUSE_DATABASE}.inferred"
$CLICKHOUSE_CLIENT -q "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'inferred' ORDER BY position"
as_user "CREATE TABLE ${CLICKHOUSE_DATABASE}.declared (missing Int64) ENGINE = KDB('$DIR/hdb', 'trade')"

echo "--- A database with two segments in the storage: the grant for one of them is not enough, also for its partitions"
as_user "SELECT count() FROM kdb('$DIR/two', 'trade') WHERE date = '2024-01-02'"
$CLICKHOUSE_CLIENT -q "GRANT READ ON S3('$BUCKET/${PREFIX}/db2/.*') TO $USER"
as_user "SELECT count() FROM kdb('$DIR/two', 'trade') WHERE date = '2024-01-02'"
as_user "SELECT count() FROM kdb('$DIR/two', 'trade')"

$CLICKHOUSE_CLIENT -q "DROP USER $USER"
for object in "${OBJECTS[@]}"
do
    ${CLICKHOUSE_CURL} --fail -X DELETE "$BUCKET/$object" > /dev/null
done
# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE inferred;
    DROP TABLE trade;
"

rm -rf "$DIR"
