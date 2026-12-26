#!/usr/bin/env bash
# Tags: distributed, no-replicated-database
# Tag no-replicated-database: a `File` table with the format `auto` reads its file at CREATE, and each replica has its own `user_files`

# A new `CREATE TABLE ... AS file(...)` without a column list is stored as a table of the `File` engine:
# `File(format, path[, compression])`, without `structure`.
# A query with a column list, a copy `AS` such a table, an array of paths, a file of the `Distributed` format and
# a file descriptor (`clickhouse-local`) keep the table function.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Every file of the test is in this directory of `user_files`.
dir="${CLICKHOUSE_DATABASE}_06314"
p="currentDatabase() || '_06314/'"

function cleanup()
{
    rm -rf "${CLICKHOUSE_USER_FILES:?}/${dir}"
}
trap cleanup EXIT

# The file of a pending asynchronous insert (the `Distributed` format) is made by `clickhouse-local` in its own
# directory, as in 05871_file_distributed_format_subset_of_columns.
local_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"
local_config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local.xml"
rm -rf "$local_dir"
mkdir -p "$local_dir" "${CLICKHOUSE_USER_FILES}/${dir}/key=7"
cat > "$local_config" <<EOF
<clickhouse>
    <remote_servers>
        <test_shard_localhost>
            <shard><replica><host>localhost</host><port>9000</port></replica></shard>
        </test_shard_localhost>
    </remote_servers>
</clickhouse>
EOF
${CLICKHOUSE_LOCAL} --config-file "$local_config" --path "$local_dir" --query "
    CREATE TABLE data (id UInt32, s String) ENGINE = Null;
    CREATE TABLE dist AS data ENGINE = Distributed(test_shard_localhost, currentDatabase(), data) SETTINGS flush_on_detach = 0;
    SYSTEM STOP DISTRIBUTED SENDS dist;
    INSERT INTO dist SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0 VALUES (1, 'a'), (2, 'bb'), (3, 'ccc');
"
cp "$(find "$local_dir" -path '*shard*' -name '*.bin' | head -n 1)" "${CLICKHOUSE_USER_FILES}/${dir}/key=7/d.bin"
rm -rf "$local_dir" "$local_config"
printf ' a \n' > "${CLICKHOUSE_USER_FILES}/${dir}/trim.csv"

show_tables="SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db') FROM system.tables WHERE database = currentDatabase() ORDER BY name"

$CLICKHOUSE_CLIENT -q "
    SET schema_inference_make_columns_nullable = 0, use_hive_partitioning = 1, engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file(${p} || 'a.csv', 'CSV', 'x UInt32, s String') SELECT * FROM values('x UInt32, s String', (1, 'a'), (2, 'b'));
    INSERT INTO FUNCTION file(${p} || 'b.csv', 'CSV', 'x UInt32, s String') SELECT * FROM values('x UInt32, s String', (3, 'c'));
    INSERT INTO FUNCTION file(${p} || 'c.csv.gz', 'CSV', 'x UInt32, s String', 'gzip') SELECT * FROM values('x UInt32, s String', (4, 'd'));
    INSERT INTO FUNCTION file(${p} || 'data', 'JSONEachRow', 'x UInt32, s String') SELECT * FROM values('x UInt32, s String', (5, 'e'), (6, 'f'));
    INSERT INTO FUNCTION file(${p} || 'key=7/h.csv', 'CSV', 'x UInt32, s String') SELECT * FROM values('x UInt32, s String', (8, 'h'));

    CREATE TABLE t_file AS file(${p} || 'a.csv', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_file_compression AS file(${p} || 'c.csv.gz', 'CSV', 'x UInt32, s String', 'gzip');
    -- The format is taken from the file name, the columns are inferred.
    CREATE TABLE t_file_inferred AS file(${p} || 'a.csv');
    -- The name gives no format: the engine detects it from the file, and the stored definition names it.
    CREATE TABLE t_file_auto AS file(${p} || 'data', 'auto', 'x UInt32, s String');
    CREATE TABLE t_file_glob AS file(${p} || '{a,b}.csv', 'CSV', 'x UInt32, s String');
    -- The Hive partition column is in the stored column list.
    CREATE TABLE t_file_hive AS file(${p} || 'key=7/h.csv');
    CREATE TABLE t_file_archive AS file(${p} || 'none.zip :: a.csv', 'CSV', 'x UInt32');
    -- The table reads with the format settings of the server, the function with those of the query.
    CREATE TABLE t_file_settings AS file(${p} || 'trim.csv', 'CSV', 's String');

    -- These keep the table function.
    CREATE TABLE t_file_list (x UInt32, s String) AS file(${p} || 'a.csv', 'CSV');
    CREATE TABLE t_file_copy AS t_file_list;
    CREATE TABLE t_file_array AS file([${p} || 'a.csv', ${p} || 'b.csv'], 'CSV', 'x UInt32, s String');
    CREATE TABLE t_file_distributed AS file(${p} || 'key=7/d.bin', 'Distributed');

    SELECT '--- the definitions';
    ${show_tables};
    SHOW CREATE TABLE t_file FORMAT TSVRaw;

    -- The table and the function read the same.
    SELECT '--- t_file';
    SELECT * FROM t_file ORDER BY ALL;
    SELECT * FROM file(${p} || 'a.csv', 'CSV', 'x UInt32, s String') ORDER BY ALL;
    SELECT '--- t_file_compression';
    SELECT * FROM t_file_compression ORDER BY ALL;
    SELECT * FROM file(${p} || 'c.csv.gz', 'CSV', 'x UInt32, s String', 'gzip') ORDER BY ALL;
    SELECT '--- t_file_inferred';
    SELECT * FROM t_file_inferred ORDER BY ALL;
    SELECT * FROM file(${p} || 'a.csv') ORDER BY ALL;
    SELECT '--- t_file_auto';
    SELECT * FROM t_file_auto ORDER BY ALL;
    SELECT * FROM file(${p} || 'data', 'auto', 'x UInt32, s String') ORDER BY ALL;
    SELECT '--- t_file_glob';
    SELECT * FROM t_file_glob ORDER BY ALL;
    SELECT * FROM file(${p} || '{a,b}.csv', 'CSV', 'x UInt32, s String') ORDER BY ALL;
    SELECT '--- t_file_hive';
    SELECT * FROM t_file_hive ORDER BY ALL;
    SELECT * FROM file(${p} || 'key=7/h.csv') ORDER BY ALL;
    SELECT '--- t_file_settings';
    SELECT concat('[', s, ']') FROM t_file_settings SETTINGS input_format_csv_trim_whitespaces = 0;
    SELECT concat('[', s, ']') FROM file(${p} || 'trim.csv', 'CSV', 's String') SETTINGS input_format_csv_trim_whitespaces = 0;
    SELECT '--- t_file_distributed';
    SELECT id, key FROM t_file_distributed ORDER BY id;

    DETACH TABLE t_file;
    ATTACH TABLE t_file;
    DETACH TABLE t_file_compression;
    ATTACH TABLE t_file_compression;
    DETACH TABLE t_file_inferred;
    ATTACH TABLE t_file_inferred;
    DETACH TABLE t_file_auto;
    ATTACH TABLE t_file_auto;
    DETACH TABLE t_file_glob;
    ATTACH TABLE t_file_glob;
    DETACH TABLE t_file_hive;
    ATTACH TABLE t_file_hive;
    DETACH TABLE t_file_archive;
    ATTACH TABLE t_file_archive;
    DETACH TABLE t_file_settings;
    ATTACH TABLE t_file_settings;
    DETACH TABLE t_file_list;
    ATTACH TABLE t_file_list;
    DETACH TABLE t_file_copy;
    ATTACH TABLE t_file_copy;
    DETACH TABLE t_file_array;
    ATTACH TABLE t_file_array;
    DETACH TABLE t_file_distributed;
    ATTACH TABLE t_file_distributed;
    SELECT '--- after ATTACH';
    SELECT * FROM t_file_auto ORDER BY ALL;
    SELECT * FROM t_file_hive ORDER BY ALL;

    SELECT '--- the definitions after the tables are attached again';
    ${show_tables};

    DROP TABLE t_file;
    DROP TABLE t_file_compression;
    DROP TABLE t_file_inferred;
    DROP TABLE t_file_auto;
    DROP TABLE t_file_glob;
    DROP TABLE t_file_hive;
    DROP TABLE t_file_archive;
    DROP TABLE t_file_settings;
    DROP TABLE t_file_copy;
    DROP TABLE t_file_list;
    DROP TABLE t_file_array;
    DROP TABLE t_file_distributed;
" | sed "s/${CLICKHOUSE_DATABASE}/db/g"

# In `clickhouse-local` a path is stored as the engine, and a file descriptor keeps the table function.
echo "--- clickhouse-local"
echo 1 | $CLICKHOUSE_LOCAL -q "
    CREATE TABLE t_stdin AS file('stdin', 'CSV', 'x UInt32');
    CREATE TABLE t_path AS file('${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv', 'CSV', 'x UInt32');
    SELECT name, replaceAll(create_table_query, '${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}', 'TMP')
    FROM system.tables WHERE database = currentDatabase() AND name IN ('t_stdin', 't_path') ORDER BY name;
    SELECT * FROM t_stdin;
"
