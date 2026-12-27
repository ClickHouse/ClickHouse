#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: with a replicated access storage, the entity serialization round trip widens `GRANT READ ON FILE`
# to both `READ` and `WRITE` (see issue #111402), so the test could not tell them apart.

# The setting that enables the `kdb` table function and the `KDB` table engine, the directories where a table can be,
# and the grants that a user needs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
OUTSIDE="$(realpath "${CLICKHOUSE_TMP:?}")/${CLICKHOUSE_TEST_UNIQUE_NAME:?}_outside"
# Enough steps up from any directory to get to the root.
UP=$(printf '/..%.0s' {1..64})
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT -q "
    SELECT '--- The setting';
    SELECT * FROM kdb('$DIR/t'); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO FUNCTION kdb('$DIR/t') SELECT 1 AS x; -- { serverError SUPPORT_IS_DISABLED }
    CREATE TABLE t (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/t'); -- { serverError SUPPORT_IS_DISABLED }

    SET enable_kdb = 1;
    CREATE TABLE t (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/t');
    INSERT INTO t VALUES (1, 'a');
    CREATE TABLE f AS kdb('$DIR/t');

    -- The tables that exist are used and loaded without the setting.
    SET enable_kdb = 0;
    INSERT INTO t VALUES (2, 'b');
    DETACH TABLE t;
    ATTACH TABLE t;
    DETACH TABLE f;
    ATTACH TABLE f;
    SELECT * FROM t ORDER BY x;
    SELECT * FROM f ORDER BY x;
    CREATE TABLE g AS kdb('$DIR/t'); -- { serverError SUPPORT_IS_DISABLED }
    CREATE TABLE g AS t; -- { serverError SUPPORT_IS_DISABLED }
    DROP TABLE f;
    DROP TABLE t;
"

mkdir -p "$DIR/seg"
echo "$OUTSIDE" > "$DIR/seg/par.txt"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The path';
    -- A path that is not full is a path in the directory of the files of users.
    SELECT * FROM kdb('$(basename "$DIR")/t') ORDER BY x;
    SELECT * FROM kdb('$(basename "$DIR")', 't') ORDER BY x;
    -- The server does not read and does not write anywhere else.
    SELECT * FROM kdb('$OUTSIDE/t'); -- { serverError DATABASE_ACCESS_DENIED }
    SELECT * FROM kdb('$OUTSIDE', 't'); -- { serverError DATABASE_ACCESS_DENIED }
    SELECT * FROM kdb('$DIR$UP$OUTSIDE/t'); -- { serverError DATABASE_ACCESS_DENIED }
    SELECT * FROM kdb('../t'); -- { serverError DATABASE_ACCESS_DENIED }
    INSERT INTO FUNCTION kdb('$OUTSIDE/t') SELECT 1 AS x; -- { serverError DATABASE_ACCESS_DENIED }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$OUTSIDE/t'); -- { serverError DATABASE_ACCESS_DENIED }
    -- The name of a table is the name of a directory in the database.
    SELECT * FROM kdb('$DIR', '../t'); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM kdb('$DIR', ''); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM kdb(''); -- { serverError BAD_ARGUMENTS }
    SELECT * FROM kdb(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
    SELECT * FROM kdb('$DIR', 't', 'more'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
    -- A segment of a database that is not in the directory of the files of users.
    SELECT * FROM kdb('$DIR/seg', 't'); -- { serverError DATABASE_ACCESS_DENIED }
    INSERT INTO FUNCTION kdb('$DIR/seg', 't') PARTITION BY int SELECT 1 AS int, 1 AS x; -- { serverError DATABASE_ACCESS_DENIED }
"
[ -e "$OUTSIDE" ] && echo "Something is written outside" || echo "Nothing is written outside"

echo "--- clickhouse-local uses any path"
$CLICKHOUSE_LOCAL --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$OUTSIDE/t') SELECT number AS x, toLowCardinality(toString(number)) AS s FROM numbers(3);
    SELECT * FROM kdb('$OUTSIDE/t') ORDER BY x;
    SELECT * FROM kdb('$OUTSIDE', 't') ORDER BY x;
"
rm -rf "$OUTSIDE"

USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="${CLICKHOUSE_DATABASE}.kdb_access"

# Runs a query as the user and prints the beginning of its result (or "ok" if it has none), or the grant that it lacks.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$USER" --enable_kdb 1 -q "$1" 2>&1)
    if [ -z "$output" ]; then
        echo "ok"
    else
        echo "$output" | grep -o -E "^[0-9]+$|^x|necessary to have the grant [A-Z ]+ ON [A-Z]+|\([A-Z_]+\)$" | head -n 1
    fi
}

function run_all()
{
    as_user "SELECT count() FROM kdb('$DIR/t')"
    as_user "DESCRIBE TABLE kdb('$DIR/t')"
    as_user "INSERT INTO TABLE FUNCTION kdb('$DIR/sink') SELECT 1 AS x"
    as_user "CREATE TABLE $TABLE (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/t')"
    as_user "CREATE TABLE $TABLE AS kdb('$DIR/t')"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $TABLE"
}

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $USER;
    CREATE USER $USER;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $USER;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $USER"

echo "--- No grants on the source"
run_all
[ -e "$DIR/sink" ] && echo "The table is created" || echo "The table is not created"

echo "--- READ"
$CLICKHOUSE_CLIENT -q "GRANT READ ON FILE TO $USER"
run_all
[ -e "$DIR/sink" ] && echo "The table is created" || echo "The table is not created"

echo "--- WRITE"
$CLICKHOUSE_CLIENT -q "REVOKE READ ON FILE FROM $USER; GRANT WRITE ON FILE TO $USER"
run_all
[ -e "$DIR/sink" ] && echo "The table is created" || echo "The table is not created"

echo "--- A table that exists needs only the grants on the table"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    REVOKE WRITE ON FILE FROM $USER;
    CREATE TABLE $TABLE (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/t')"
as_user "SELECT count() FROM $TABLE"
as_user "INSERT INTO $TABLE VALUES (3, 'c')"
as_user "SELECT count() FROM $TABLE"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE $TABLE;
    DROP USER $USER"

rm -rf "$DIR"
