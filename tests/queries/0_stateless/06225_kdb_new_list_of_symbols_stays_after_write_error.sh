#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the fail points are global for the server, and an insert of another test into a kdb+ table would hit them.
# Tag no-fasttest: the Fast test build has no fail points.

# The list of symbols of a kdb+ database (the file `sym`) is one for all its tables and for every program that writes
# to the database. An `INSERT` puts its new symbols there before it writes the rows, and from that moment another program
# can write rows that refer to them, without adding a symbol of its own. So an `INSERT` that does not get to write
# its rows leaves the list as it is, also when it has created the list: the rows of the other program refer to it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

PAUSE_FAILPOINT=kdb_pause_before_first_column_is_appended
ERROR_FAILPOINT=kdb_fail_after_first_table_of_block

# The fail points do not stay for the other tests, whatever happens here.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE_FAILPOINT; SYSTEM DISABLE FAILPOINT $ERROR_FAILPOINT"' EXIT

# The files and the directories of a directory.
function files()
{
    (cd "$1" && find . -mindepth 1 | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//')
}

function size_of_list()
{
    wc -c < "$DIR/db/sym" | tr -d ' '
}

echo '--- An INSERT creates the database with its list of symbols, and waits before it writes the rows'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $PAUSE_FAILPOINT; SYSTEM ENABLE FAILPOINT $ERROR_FAILPOINT"
# The rows of the first partition are written after the wait, and the second partition is not written.
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
        SELECT toDate32('2024-01-01') + number AS date, toLowCardinality('x') AS s FROM numbers(2); -- { serverError FAULT_INJECTED }
" &
timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $PAUSE_FAILPOINT PAUSE" || echo "No query has got to the fail point $PAUSE_FAILPOINT"
echo "the list has $(size_of_list) bytes"

echo '--- Another program writes rows of another table with the symbol of the INSERT'
# It is another process: the writers of one server wait for each other.
$CLICKHOUSE_LOCAL --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 'other') PARTITION BY date SELECT toDate32('2024-01-03') AS date, toLowCardinality('x') AS s;
    SELECT 'the rows of the other program', date, s FROM kdb('$DIR/db', 'other');
"
# The size of the list does not tell that somebody else refers to it.
echo "the list has $(size_of_list) bytes"

echo '--- The INSERT does not write its rows'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $PAUSE_FAILPOINT"
wait
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $ERROR_FAILPOINT"
echo "what is left: $(files "$DIR/db")"
echo "the list has $(size_of_list) bytes"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT 'the rows of the other program', date, s FROM kdb('$DIR/db', 'other');

    SELECT '--- A new symbol gets the next place in the list, and not the place of the symbol that the rows refer to';
    INSERT INTO FUNCTION kdb('$DIR/db', 'third') PARTITION BY date SELECT toDate32('2024-01-04') AS date, toLowCardinality('y') AS s;
    SELECT 'the rows of the other program', date, s FROM kdb('$DIR/db', 'other');
    SELECT 'the rows of the third table', date, s FROM kdb('$DIR/db', 'third');

    SELECT '--- The INSERT can be repeated';
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
        SELECT toDate32('2024-01-01') + number AS date, toLowCardinality('x') AS s FROM numbers(2);
    SELECT 'the rows of the INSERT', date, s FROM kdb('$DIR/db', 't') ORDER BY date;
"
echo "the list has $(size_of_list) bytes"

rm -rf "$DIR"
