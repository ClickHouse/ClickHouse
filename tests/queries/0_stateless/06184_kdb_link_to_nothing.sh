#!/usr/bin/env bash

# A symbolic link that leads to nothing on the way to a new kdb+ table, or in its place: a directory cannot be created
# below it or instead of it, so a `CREATE TABLE` and an `INSERT` are refused with an error of their own,
# and the link, which the `INSERT` did not create, is not removed when the `INSERT` fails.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"
ln -s "$DIR/nowhere" "$DIR/link"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A link to nothing on the way to the directory';
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/link/t'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/link', 't'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (date Date32, x Int64) ENGINE = KDB('$DIR/link', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/link/t') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/link', 't') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/link', 't') PARTITION BY date SELECT toDate32('2024-01-02') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }

    SELECT '--- A link to nothing in the place of the directory';
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/link'); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/link') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }

    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'bad';
"

echo "--- The link is where it was"
ls "$DIR"
readlink "$DIR/link" | sed "s|$DIR|DIR|"

# The link leads to a directory now, so the table is created where it leads to.
mkdir "$DIR/nowhere"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A link to a directory';
    INSERT INTO FUNCTION kdb('$DIR/link/t') SELECT number AS x FROM numbers(3);
    SELECT sum(x) FROM kdb('$DIR/link/t');
"
ls "$DIR/nowhere"

rm -rf "$DIR"
