#!/usr/bin/env bash

# With `engine_file_allow_create_multiple_files`, a read also finds the numbered files an INSERT created
# next to the path (`x.json` -> `x.1.json`, ...), so they are read again after DETACH/ATTACH.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
FULL_DIR="${CLICKHOUSE_USER_FILES:?}/${DIR}"
rm -rf "${FULL_DIR:?}"
trap 'rm -rf "${FULL_DIR:?}"' EXIT

# The test runner randomizes `async_insert`, which would batch the INSERTs into one file.
INSERT_SETTINGS="SETTINGS async_insert = 0"
MULTIPLE_SETTINGS="SETTINGS engine_file_allow_create_multiple_files = 1, async_insert = 0"
READ_SETTINGS="SETTINGS engine_file_allow_create_multiple_files = 1, engine_file_skip_empty_files = 1"

echo "-- a table with a path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_path (x UInt64) ENGINE = File(JSON, '${DIR}/test_file.json');
    INSERT INTO t_path ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO t_path ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    DETACH TABLE t_path;
    ATTACH TABLE t_path;
    SELECT 'without the setting', _file, count() FROM t_path GROUP BY _file ORDER BY _file;
    SELECT 'with the setting', _file, count() FROM t_path GROUP BY _file ORDER BY _file ${READ_SETTINGS};
    INSERT INTO t_path ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    SELECT 'after one more insert', _file, count() FROM t_path GROUP BY _file ORDER BY _file ${READ_SETTINGS};
    DROP TABLE t_path;
"

echo "-- a table without a path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_dir (x UInt64) ENGINE = File(JSON);
    INSERT INTO t_dir ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO t_dir ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    DETACH TABLE t_dir;
    ATTACH TABLE t_dir;
    SELECT 'with the setting', _file, count() FROM t_dir GROUP BY _file ORDER BY _file ${READ_SETTINGS};
    DROP TABLE t_dir;
"

echo "-- the file table function: gaps and names the writer does not create"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${DIR}/f.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/f.json', 'JSON', 'x UInt64') ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/f.json', 'JSON', 'x UInt64') ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/f.5.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/f.05.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/f.x.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    SELECT 'with the setting', _file, count() FROM file('${DIR}/f.json', 'JSON', 'x UInt64') GROUP BY _file ORDER BY _file ${READ_SETTINGS};
    SELECT 'without the setting', _file, count() FROM file('${DIR}/f.json', 'JSON', 'x UInt64') GROUP BY _file ORDER BY _file;
"

echo "-- TRUNCATE of a table without a path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_trunc_dir (x UInt64) ENGINE = File(JSON);
    INSERT INTO t_trunc_dir ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO t_trunc_dir ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    DETACH TABLE t_trunc_dir;
    ATTACH TABLE t_trunc_dir;
    INSERT INTO t_trunc_dir ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
"
$CLICKHOUSE_CLIENT --engine_file_allow_create_multiple_files=1 -q "TRUNCATE TABLE t_trunc_dir"
$CLICKHOUSE_CLIENT -q "
    SELECT 'after truncate', count() FROM t_trunc_dir ${READ_SETTINGS};
    DROP TABLE t_trunc_dir;
"

echo "-- TRUNCATE of a table with a path"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_trunc_path (x UInt64) ENGINE = File(JSON, '${DIR}/trunc.json');
    INSERT INTO t_trunc_path ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO t_trunc_path ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
    DETACH TABLE t_trunc_path;
    ATTACH TABLE t_trunc_path;
    INSERT INTO t_trunc_path ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
"
$CLICKHOUSE_CLIENT --engine_file_allow_create_multiple_files=1 -q "TRUNCATE TABLE t_trunc_path" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "SELECT 'after the refused truncate', count() FROM t_trunc_path ${READ_SETTINGS}"
$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE t_trunc_path"
$CLICKHOUSE_CLIENT -q "
    SELECT 'after truncate without the setting', _file, count() FROM t_trunc_path GROUP BY _file ORDER BY _file ${READ_SETTINGS};
    DROP TABLE t_trunc_path;
"

echo "-- rename_files_after_processing"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('${DIR}/q.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/r.json', 'JSON', 'x UInt64') ${INSERT_SETTINGS} SELECT * FROM numbers(10);
    INSERT INTO FUNCTION file('${DIR}/r.json', 'JSON', 'x UInt64') ${MULTIPLE_SETTINGS} SELECT * FROM numbers(10);
"
$CLICKHOUSE_CLIENT --engine_file_allow_create_multiple_files=1 --rename_files_after_processing='processed_%a' \
    -q "SELECT 'no numbered files', count() FROM file('${DIR}/q.json', 'JSON', 'x UInt64')"
$CLICKHOUSE_CLIENT --engine_file_allow_create_multiple_files=1 --rename_files_after_processing='processed_%a' \
    -q "SELECT count() FROM file('${DIR}/r.json', 'JSON', 'x UInt64')" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
for f in "${FULL_DIR}"/q.* "${FULL_DIR}"/r.* "${FULL_DIR}"/processed_[qr].*; do
    [ -e "$f" ] && basename "$f"
done | LC_ALL=C sort
