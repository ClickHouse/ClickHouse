#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

prefix="${CLICKHOUSE_TEST_UNIQUE_NAME}_mysqldump"
repeated="${prefix}_repeated.sql"
implicit="${prefix}_implicit.sql"
case_names="${prefix}_case.sql"
eof="${prefix}_eof.sql"
semicolon="${prefix}_semicolon.sql"
count_mode="${prefix}_count_mode.sql"
trap 'rm -f -- "${CLICKHOUSE_USER_FILES}/"{"$repeated","$implicit","$case_names","$eof","$semicolon","$count_mode"}' EXIT

cat > "${CLICKHOUSE_USER_FILES}/${repeated}" <<'SQL'
CREATE TABLE src (a int,b int);
INSERT INTO src (a,b) VALUES (1,10);
INSERT INTO src (a,b) VALUES (2,20);
INSERT INTO src (b,a) VALUES (30,3);
REPLACE INTO src (b,a) VALUES (40,4);
INSERT INTO src (a,b) VALUES (5,50);
SQL
cp "${CLICKHOUSE_USER_FILES}/${repeated}" "${CLICKHOUSE_USER_FILES}/${eof}"
printf '%s' 'INSERT INTO src (a,b) VALUES' >> "${CLICKHOUSE_USER_FILES}/${eof}"
cp "${CLICKHOUSE_USER_FILES}/${repeated}" "${CLICKHOUSE_USER_FILES}/${semicolon}"
printf '%s' 'INSERT INTO src (a,b) VALUES;' >> "${CLICKHOUSE_USER_FILES}/${semicolon}"

cat > "${CLICKHOUSE_USER_FILES}/${implicit}" <<'SQL'
CREATE TABLE src (b int,a int);
INSERT INTO src VALUES (10,1);
INSERT INTO src VALUES (20,2);
SQL
cat > "${CLICKHOUSE_USER_FILES}/${case_names}" <<'SQL'
CREATE TABLE src (id int,b int);
INSERT INTO src (ID,B) VALUES (1,10);
INSERT INTO src (id,b) VALUES (2,20);
SQL
cat > "${CLICKHOUSE_USER_FILES}/${count_mode}" <<'SQL'
INSERT INTO src (a,b) VALUES (1,10);
INSERT INTO src (a,c) VALUES (2,20);
SQL
touch -d '2000-01-01 00:00:00' "${CLICKHOUSE_USER_FILES}/${count_mode}"

${CLICKHOUSE_CLIENT} --multiquery --format TabSeparated <<SQL
SET input_format_mysql_dump_table_name = 'src', input_format_mysql_dump_map_column_names = 1,
    max_block_size = 1, optimize_count_from_files = 1, input_format_allow_errors_num = 0,
    input_format_allow_errors_ratio = 0, use_cache_for_count_from_files = 0;

SELECT a, b FROM file('${repeated}', MySQLDump, 'a Int64,b Int64') ORDER BY a;
SELECT count() FROM file('${repeated}', MySQLDump, 'a Int64,b Int64');
SELECT n, b FROM format(MySQLDump, 'n UInt64,b UInt64', 'CREATE TABLE src (n int, b BIT(8));
    INSERT INTO src (n,b) VALUES (1,_binary \'A\');
    INSERT INTO src (b,n) VALUES (_binary \'B\',2);') ORDER BY n;
SELECT a, b FROM file('${implicit}', MySQLDump, 'a Int64,b Int64') ORDER BY a;
SELECT ID, B FROM file('${case_names}', MySQLDump, 'ID Int64,B Int64') ORDER BY ID; -- { serverError INCORRECT_DATA }
SELECT a, b FROM file('${eof}', MySQLDump, 'a Int64,b Int64') ORDER BY a;
SELECT count() FROM file('${eof}', MySQLDump, 'a Int64,b Int64');
SELECT a, b FROM file('${semicolon}', MySQLDump, 'a Int64,b Int64') ORDER BY a; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT count() FROM file('${semicolon}', MySQLDump, 'a Int64,b Int64'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

SET use_cache_for_count_from_files = 1, input_format_mysql_dump_map_column_names = 0;
SELECT count() FROM file('${count_mode}', MySQLDump, 'a Int64,b Int64');
SELECT number_of_rows FROM system.schema_inference_cache
WHERE storage = 'File' AND format = 'MySQLDump' AND endsWith(source, '/${count_mode}')
  AND position(additional_format_info, 'map_column_names=false') > 0;
SET input_format_mysql_dump_map_column_names = 1;
SELECT count() FROM file('${count_mode}', MySQLDump, 'a Int64,b Int64'); -- { serverError INCORRECT_DATA }
SQL
