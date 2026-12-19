#!/usr/bin/env bash

# The paths of kdb+ tables with symbolic links in them. A link inside of `user_files_path` is followed, as it is
# for the `file` table function, but `..` after a link is taken from where the link leads to, so it does not
# get out of `user_files_path` unnoticed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
OUTSIDE="$(realpath "${CLICKHOUSE_TMP:?}")/${CLICKHOUSE_TEST_UNIQUE_NAME:?}_outside"
rm -rf "$DIR" "$OUTSIDE"
mkdir -p "$DIR/seg" "$OUTSIDE/inner"
chmod 777 "$OUTSIDE" "$OUTSIDE/inner"
ln -s "$OUTSIDE/inner" "$DIR/link"

# A table next to the directory where the link leads to: `link/../secret`.
$CLICKHOUSE_LOCAL --enable_kdb 1 -q "INSERT INTO FUNCTION kdb('$OUTSIDE/secret') SELECT 42 AS x"
# A segment of a database that is out of `user_files_path` in the same way.
echo "$DIR/link/.." > "$DIR/seg/par.txt"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A link is followed';
    INSERT INTO FUNCTION kdb('$DIR/link/t') SELECT number AS x FROM numbers(3);
    SELECT * FROM kdb('$DIR/link/t') ORDER BY x;
    INSERT INTO FUNCTION kdb('$DIR/link/t') SELECT 3 AS x;
    SELECT count() FROM kdb('$DIR/link', 't');

    SELECT '--- Two dots after a link';
    SELECT * FROM kdb('$DIR/link/../secret'); -- { serverError DATABASE_ACCESS_DENIED }
    SELECT * FROM kdb('$DIR/link/..', 'secret'); -- { serverError DATABASE_ACCESS_DENIED }
    INSERT INTO FUNCTION kdb('$DIR/link/../written') SELECT 1 AS x; -- { serverError DATABASE_ACCESS_DENIED }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/link/../secret'); -- { serverError DATABASE_ACCESS_DENIED }
    SELECT * FROM kdb('$DIR/seg', 'secret'); -- { serverError DATABASE_ACCESS_DENIED }
    INSERT INTO FUNCTION kdb('$DIR/seg', 'written') PARTITION BY int SELECT 1 AS int, 2 AS x; -- { serverError DATABASE_ACCESS_DENIED }
    -- The same two dots are fine where they stay inside.
    INSERT INTO FUNCTION kdb('$DIR/seg/../inside') SELECT 5 AS x;
    SELECT * FROM kdb('$DIR/seg/../inside');
"

echo "--- What is where the link leads to"
ls "$OUTSIDE/inner"
echo "--- What is next to it"
ls "$OUTSIDE"

rm -rf "$DIR" "$OUTSIDE"
