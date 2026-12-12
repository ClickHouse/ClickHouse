#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the SQLite library, which the fast test does not build.

# `fetchSQLiteTableStructure` reads the structure of a SQLite table from the `table_xinfo` pragma.
#
# 1. A column that `table_xinfo` reports with `hidden` = 1 is a hidden column of a virtual table,
#    which `SELECT *` does not return (https://www.sqlite.org/vtab.html, "2.6. Hidden columns in
#    virtual tables"), so it must be left out of the structure. The argument column `arg` of the
#    `pragma_table_list` table-valued function is such a column
#    (https://www.sqlite.org/pragma.html#pragfunc).
# 2. A `sqlite3_step` that reports an error instead of a row or the end of the result set
#    (https://www.sqlite.org/c3ref/step.html) must be reported as an error and must not be taken for
#    a table without columns. The two outcomes are told apart through the SQLite database engine: a
#    name for which no structure is produced is simply not a table of the database (UNKNOWN_TABLE),
#    while a failing step makes the query fail (SQLITE_ENGINE_ERROR). The failing step here comes
#    from a table that `sqlite_master` declares as a virtual table of a module the server does not
#    have, as happens when the database was written by an application that loaded an extension:
#    SQLite resolves the module while stepping the pragma and reports "no such module"
#    (https://www.sqlite.org/vtab.html).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite"
rm -f "$DB"
trap 'rm -f "$DB"' EXIT

python3 - "$DB" <<'PY'
import sqlite3
import sys

connection = sqlite3.connect(sys.argv[1])
connection.execute("CREATE TABLE t(a INTEGER, b TEXT)")
connection.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two')")
# `t_ext` is created as an ordinary table and then re-declared as a virtual table of a module that
# does not exist; `sqlite_master` keeps `type = 'table'`, so it is a table of the database.
connection.execute("CREATE TABLE t_ext(x INTEGER)")
connection.execute("PRAGMA writable_schema = ON")
connection.execute("UPDATE sqlite_master SET sql = 'CREATE VIRTUAL TABLE t_ext USING missing_extension' WHERE name = 't_ext'")
connection.execute("PRAGMA writable_schema = OFF")
connection.commit()
connection.close()
PY

echo 'Structure of a table with a hidden column: the hidden `arg` column is not part of it'
${CLICKHOUSE_LOCAL} --query "DESCRIBE sqlite('${DB}', 'pragma_table_list')" | cut -f1,2

echo 'A read returns exactly those columns'
${CLICKHOUSE_LOCAL} --query "SELECT * FROM sqlite('${DB}', 'pragma_table_list') WHERE name = 't'"

echo 'An ordinary table of the same database is readable through the SQLite database engine'
${CLICKHOUSE_LOCAL} --query "CREATE DATABASE sqlite_db ENGINE = SQLite('${DB}'); SELECT a, b FROM sqlite_db.t ORDER BY a"

echo 'A name with no structure is not a table of the database'
${CLICKHOUSE_LOCAL} --query "CREATE DATABASE sqlite_db ENGINE = SQLite('${DB}'); SELECT a FROM sqlite_db.absent" 2>&1 | grep -oF 'UNKNOWN_TABLE'

echo 'A structure fetch that fails in a step fails the query instead'
${CLICKHOUSE_LOCAL} --query "CREATE DATABASE sqlite_db ENGINE = SQLite('${DB}'); SELECT x FROM sqlite_db.t_ext" 2>&1 | grep -oF 'SQLITE_ENGINE_ERROR'
