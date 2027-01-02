#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the SQLite library, which is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `Enum` constant compared with a column of an external database must reach that database the way the
# comparison reads the constant: by name against a string, by value against a number. That is the contract of
# `renderEnumLeaves` (the comment above it in src/Storages/transformQueryForExternalDatabaseAnalyzer.cpp), and
# it exists so that the filter the external database applies selects exactly the rows the local filter selects.
# The rewrite descends into a tuple constant element by element and keeps the element names of a named tuple.
# When an `Enum` leaf faces an operand that is neither a string nor a number, the constant cannot be written
# at all: the conjunct is then applied locally instead, so the selected rows must be the same either way.
#
# Unlike 05321_sqlite_pushdown_enum_constant.sh, which compares unnamed tuple constants with tuples of plain
# columns, this covers a *named* tuple constant, an `Enum` inside the *operand* tuple, and a `Dynamic` operand
# facing a tuple constant.

DB_PATH="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_sqlite_enum_leaf.db"
trap 'rm -f "$DB_PATH"' EXIT
rm -f "$DB_PATH"

# A STRICT table, so that a filter on these columns is pushed down at all. The `sqlite3` command line tool is
# not part of every test image, so the fixture is written through the `sqlite3` module of Python.
python3 - "$DB_PATH" <<'PY'
import sqlite3
import sys

connection = sqlite3.connect(sys.argv[1])
connection.execute("CREATE TABLE tbl (s TEXT NOT NULL, n INTEGER NOT NULL) STRICT")
connection.executemany("INSERT INTO tbl VALUES (?, ?)", [("a", 1), ("b", 2)])
connection.commit()
connection.close()
PY

E="Enum8(\\'a\\' = 1, \\'b\\' = 2)"
NAMED_TUPLE="Tuple(x $E, y Int64)"
DDL="CREATE TABLE t (s String, n Int64) ENGINE = SQLite('${DB_PATH}', 'tbl')"

# Prints the rows the query selects, then the query that reached SQLite.
function check()
{
    ${CLICKHOUSE_LOCAL} --query "$DDL; SELECT arrayStringConcat(groupArray(s), ',') FROM (SELECT s FROM t WHERE $1 ORDER BY s)"
    ${CLICKHOUSE_LOCAL} --send_logs_level=trace --query "$DDL; SELECT s FROM t WHERE $1 FORMAT Null" 2>&1 \
        | grep -oE 'Query: SELECT .* FROM `tbl`( WHERE .*)?$'
}

# The `Enum` leaf of a named tuple constant faces the `String` column, so SQLite has to see the name 'b'. Were
# the value 2 pushed instead, the TEXT column would compare above every integer in SQLite and no row would come
# back, although the local filter selects both.
check "(s, n) <= CAST(('b', 2), '$NAMED_TUPLE')"

# The operand element is an `Enum` too, which is neither a string nor a number, so the constant cannot be
# written for SQLite: the conjunct stays local, no WHERE is pushed, and the rows are still the ones it selects.
check "(CAST(s, '$E'), n) <= CAST(('a', 1), '$NAMED_TUPLE')"

# A `Dynamic` operand is not a tuple type, so the tuple constant is not descended into, and it is not an `Enum`
# either, so again nothing is pushed and the comparison is done locally.
check "CAST(tuple(s), 'Dynamic') = CAST(tuple('b'), 'Tuple($E)')"

# The plain scalar case, as the contrast that the name does reach SQLite.
check "s = CAST('b', '$E')"
