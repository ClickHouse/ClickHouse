#!/usr/bin/env bash
# Tags: no-fasttest

# An `INSERT` into a `Merge` table writes the columns that the table to write has. For a data lake table these
# must be the columns of its current schema, not of the schema that its last direct query has seen: otherwise
# the values of a column added by another writer are silently left out. `t_writer` is a second table object
# over the same Iceberg table, standing in for an external writer. The data is read through it as well, so
# that the reads do not refresh the schema of `t_lake`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
DIR_LAZY="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_lazy/"
DB_LAZY="${CLICKHOUSE_DATABASE}_lazy"
TEST_USER="user_06017_${CLICKHOUSE_DATABASE}"
trap 'rm -rf "${DIR}" "${DIR_LAZY}"' EXIT

$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0 --async_insert 0 -m -q "
CREATE TABLE t_lake (a Int64) ENGINE = IcebergLocal('${DIR}', 'Parquet');
CREATE TABLE t_writer ENGINE = IcebergLocal('${DIR}', 'Parquet');
CREATE TABLE t_alias ENGINE = Alias(t_lake);
CREATE TABLE t_merge (a Int64, b Int64, c Int64, d Int64) ENGINE = Merge(currentDatabase(), '^t_lake\$', t_lake);
CREATE TABLE t_merge_alias (a Int64, b Int64, c Int64, d Int64) ENGINE = Merge(currentDatabase(), '^t_alias\$', t_alias);

-- The table to write has only the column \`a\` so far.
INSERT INTO t_merge VALUES (1, 1, 1, 1);
SELECT 'no columns added', * FROM t_writer ORDER BY a;

ALTER TABLE t_writer ADD COLUMN b Nullable(Int64);
INSERT INTO t_merge VALUES (2, 2, 2, 2);
SELECT 'added b', * FROM t_writer ORDER BY a;

-- An asynchronous insert resolves the table to write when the data is queued and when it is flushed.
ALTER TABLE t_writer ADD COLUMN c Nullable(Int64);
INSERT INTO t_merge SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (3, 3, 3, 3);
SELECT 'added c, asynchronous', * FROM t_writer ORDER BY a;

ALTER TABLE t_writer ADD COLUMN d Nullable(Int64);
INSERT INTO t_merge_alias VALUES (4, 4, 4, 4);
SELECT 'added d, through Alias', * FROM t_writer ORDER BY a;

-- A column removed by another writer is not written anymore, instead of failing the insert.
ALTER TABLE t_writer DROP COLUMN b;
INSERT INTO t_merge VALUES (5, 5, 5, 5);
SELECT 'dropped b', * FROM t_writer ORDER BY a;

DROP USER IF EXISTS ${TEST_USER};
CREATE USER ${TEST_USER} IDENTIFIED WITH plaintext_password BY 'password';
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_merge TO ${TEST_USER};
"

# A user with no grants on the table to write is denied before its schema is refreshed, so the refresh
# does not report the state of the table to them. Here it would fail: the files of the table are removed.
rm -rf "${DIR}"
$CLICKHOUSE_CLIENT --user "${TEST_USER}" --password password -q "INSERT INTO t_merge VALUES (6, 6, 6, 6)" 2>&1 \
    | grep -q -F '(ACCESS_DENIED)' && echo 'no grants on the table to write: ACCESS_DENIED'
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 -q "INSERT INTO t_merge VALUES (6, 6, 6, 6)" > /dev/null 2>&1 \
    || echo 'all grants: the refresh fails'

$CLICKHOUSE_CLIENT --iceberg_delete_data_on_drop 0 -m -q "
DROP TABLE t_merge_alias;
DROP TABLE t_merge;
DROP TABLE t_alias;
DROP TABLE t_writer;
DROP TABLE t_lake;
"

# In a database with `lazy_load_tables` the catalog holds a stand-in for the table to write until its first use.
# `DETACH` / `ATTACH DATABASE` installs the stand-in, as a restart does: the table to write then knows only
# the columns of its `CREATE` query.
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0 --async_insert 0 -m -q "
DROP DATABASE IF EXISTS ${DB_LAZY};
CREATE DATABASE ${DB_LAZY} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE ${DB_LAZY}.t_lake (a Int64) ENGINE = IcebergLocal('${DIR_LAZY}', 'Parquet');
CREATE TABLE ${DB_LAZY}.t_writer ENGINE = IcebergLocal('${DIR_LAZY}', 'Parquet');
CREATE TABLE ${DB_LAZY}.t_merge (a Int64, b Int64) ENGINE = Merge('${DB_LAZY}', '^t_lake\$', t_lake);
ALTER TABLE ${DB_LAZY}.t_writer ADD COLUMN b Nullable(Int64);
GRANT INSERT ON ${DB_LAZY}.t_merge TO ${TEST_USER};
GRANT INSERT(a) ON ${DB_LAZY}.t_lake TO ${TEST_USER};
DETACH DATABASE ${DB_LAZY};
ATTACH DATABASE ${DB_LAZY};
SELECT 'lazy', engine FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't_lake';

INSERT INTO ${DB_LAZY}.t_merge VALUES (1, 1);
SELECT 'lazy, added b', * FROM ${DB_LAZY}.t_writer ORDER BY a;

DETACH DATABASE ${DB_LAZY};
ATTACH DATABASE ${DB_LAZY};
"

# The stand-in is not loaded when an asynchronous insert is queued. The grants are checked against the current
# columns of the table to write already then: otherwise the insert is accepted, and dropped when it is flushed.
$CLICKHOUSE_CLIENT --user "${TEST_USER}" --password password \
    -q "INSERT INTO ${DB_LAZY}.t_merge SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (2, 2)" 2>&1 \
    | grep -q -F '(ACCESS_DENIED)' && echo 'lazy, no grant on the added column: ACCESS_DENIED when queued'

$CLICKHOUSE_CLIENT --iceberg_delete_data_on_drop 0 -m -q "
DROP DATABASE ${DB_LAZY};
DROP USER ${TEST_USER};
"
