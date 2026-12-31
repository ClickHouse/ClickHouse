#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: needs MinIO; S3, HDFS and SFTP are not in the fast test build
# Tag no-replicated-database: a named collection exists only on the server that created it, so other replicas cannot create the tables

# A new `CREATE TABLE ... AS f(...)` without a column list, where `f` is `url`, `s3`, `gcs`, `cosn`, `oss`, `hdfs` or
# `sftp`, is stored as a table of the engine of the function (`URL`, `S3`, `GCS`, `COSN`, `OSS`, `HDFS`, `SFTP`), with
# the same arguments without `structure`.
# A query with a column list, a call with `SETTINGS`, a relative URL (also one from a named collection), a `url`
# with a `Range` header (also one from a named collection), a `url` of another backend and an object storage function in a
# session that reads a change data feed keep the function.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

collection="nc_${CLICKHOUSE_DATABASE}"
# The relative `s3` tables need `s3_base` to load, so they live in a `Memory` database: a server restarted while
# they exist does not have to load them.
relative_db="${CLICKHOUSE_DATABASE}_relative"

# The `url` tables read the HTTP interface of the server: two rows, `0,0` and `1,1`.
http="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+number+AS+x,+number+AS+s+FROM+system.numbers+LIMIT+2+FORMAT+"

s3_dir="http://localhost:11111/test/${CLICKHOUSE_DATABASE}"
s3_url="${s3_dir}/a.csv"

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
echo "1" > "${data_file}"

# The tables are dropped before the named collections they hold.
function cleanup()
{
    $CLICKHOUSE_CLIENT --ast_fuzzer_any_query 0 -q "
        SET ignore_drop_queries_probability = 0;
        DROP TABLE IF EXISTS t_url, t_url_inferred, t_url_headers, t_url_password, t_url_collection, t_url_list, t_url_file, t_url_relative;
        DROP TABLE IF EXISTS t_url_range, t_url_collection_range;
        DROP TABLE IF EXISTS t_s3, t_s3_inferred, t_s3_keys, t_s3_partition, t_s3_kv, t_s3_collection, t_s3_list, t_s3_settings;
        DROP TABLE IF EXISTS t_gcs, t_cosn, t_oss, t_hdfs, t_sftp, t_sftp_password;
        DROP TABLE IF EXISTS t_s3_cdf, t_hdfs_cdf;
        DROP DATABASE IF EXISTS ${relative_db}" \
        && $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}; DROP NAMED COLLECTION IF EXISTS ${collection}_relative"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${collection} AS url = 'http://127.0.0.1:1/', format = 'TSV'"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${collection}_relative AS url = 'a.csv', format = 'CSV'"

$CLICKHOUSE_CLIENT --s3_truncate_on_insert 1 -q "
    INSERT INTO FUNCTION s3(s3_conn, filename = '${CLICKHOUSE_DATABASE}/a.csv', format = 'CSV', structure = 'x UInt32, s String')
    SELECT * FROM values('x UInt32, s String', (1, 'a'), (2, 'b'))"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_url AS url('${http}CSV', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_url_inferred AS url('${http}CSVWithNames', 'CSVWithNames');
    CREATE TABLE t_url_headers AS url('${http}CSV', 'CSV', 'x UInt32, s String', headers('X-Test' = 'secret_header'));
    CREATE TABLE t_url_password AS url('http://user:secret_password@127.0.0.1:1/data.csv', 'CSV', 'x UInt32');
    CREATE TABLE t_url_collection AS url(${collection}, url = '${http}CSV', format = 'CSV', structure = 'x UInt32, s String');

    CREATE TABLE t_s3 AS s3('${s3_url}', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_s3_inferred AS s3('${s3_url}', NOSIGN, 'CSV');
    CREATE TABLE t_s3_keys AS s3('${s3_url}', 'test', 'testtest', 'CSV', 'x UInt32, s String', 'none');
    CREATE TABLE t_s3_partition AS s3('${s3_url}', 'test', 'testtest', 'token', 'CSV', 'x UInt32, s String', 'wildcard');
    CREATE TABLE t_s3_kv AS s3('${s3_url}', format = 'CSV', structure = 'x UInt32, s String');
    CREATE TABLE t_s3_collection AS s3(s3_conn, filename = '${CLICKHOUSE_DATABASE}/a.csv', format = 'CSV', structure = 'x UInt32, s String');
    CREATE TABLE t_gcs AS gcs('${s3_url}', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_cosn AS cosn('${s3_url}', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_oss AS oss('${s3_url}', 'CSV', 'x UInt32, s String');

    CREATE TABLE t_hdfs AS hdfs('hdfs://localhost:12222/a.tsv', 'TSV', 'x UInt32');

    CREATE TABLE t_sftp AS sftp('sftp://user@127.0.0.1:1/a.csv', 'CSV', 'x UInt32');
    CREATE TABLE t_sftp_password AS sftp('sftp://user@127.0.0.1:1/a.csv', 'CSV', 'x UInt32', 'none', password = 'secret_password');
"

# These keep the table function.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_url_list (x UInt32, s String) AS url('${http}CSV', 'CSV', 'x UInt32, s String');
    CREATE TABLE t_url_file AS url('file://${data_file}', 'CSV', 'x UInt32');
    CREATE TABLE t_url_range AS url('http://127.0.0.1:1/data.csv', 'CSV', 'x UInt32', headers('Range' = 'bytes=0-1'));
    CREATE TABLE t_url_collection_range AS url(${collection}, format = 'CSV', structure = 'x UInt32',
        headers.header.name = 'Range', headers.header.value = 'bytes=0-1');
    CREATE TABLE t_s3_list (x UInt32, s String) AS s3('${s3_url}', 'CSV');
    CREATE TABLE t_s3_settings AS s3('${s3_url}', 'CSV', 'x UInt32, s String', SETTINGS input_format_csv_skip_first_lines = 1);
"
$CLICKHOUSE_CLIENT --delta_lake_snapshot_start_version 1 -q "CREATE TABLE t_s3_cdf AS s3('http://127.0.0.1:1/a.csv', NOSIGN, 'CSV', 'x UInt32')"
$CLICKHOUSE_CLIENT --delta_lake_snapshot_end_version 1 -q "CREATE TABLE t_hdfs_cdf AS hdfs('hdfs://127.0.0.1:1/a.csv', 'CSV', 'x UInt32')"
$CLICKHOUSE_CLIENT --url_base 'http://127.0.0.1:1/' -q "CREATE TABLE t_url_relative AS url('data.csv', 'CSV', 'x UInt32')"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${relative_db} ENGINE = Memory"
$CLICKHOUSE_CLIENT --s3_base "${s3_dir}/" -q "CREATE TABLE ${relative_db}.t_s3_relative AS s3('a.csv', 'CSV', 'x UInt32, s String')"
$CLICKHOUSE_CLIENT --s3_base "${s3_dir}/" -q "CREATE TABLE ${relative_db}.t_s3_collection_relative AS s3(${collection}_relative, structure = 'x UInt32, s String')"

function show_tables()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name, engine, replaceAll(replaceAll(replaceAll(create_table_query,
            'file://${data_file}', 'file://FILE'), currentDatabase(), 'db'), '127.0.0.1:${CLICKHOUSE_PORT_HTTP}', '127.0.0.1:PORT')
        FROM system.tables WHERE database = currentDatabase() ORDER BY name"
}

echo "--- the definitions"
show_tables
$CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE t_s3_keys FORMAT TSVRaw" | sed "s/${CLICKHOUSE_DATABASE}/db/g"
$CLICKHOUSE_CLIENT -q "
    SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db')
    FROM system.tables WHERE database = '${relative_db}' ORDER BY name"

# The table and the function read the same.
function compare()
{
    echo "--- $1"
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $1 ORDER BY ALL; SELECT * FROM $2 ORDER BY ALL"
}
compare t_url "url('${http}CSV', 'CSV', 'x UInt32, s String')"
compare t_url_inferred "url('${http}CSVWithNames', 'CSVWithNames')"
compare t_url_headers "url('${http}CSV', 'CSV', 'x UInt32, s String', headers('X-Test' = 'secret_header'))"
compare t_s3 "s3('${s3_url}', 'CSV', 'x UInt32, s String')"
compare t_s3_inferred "s3('${s3_url}', NOSIGN, 'CSV')"
compare t_s3_kv "s3('${s3_url}', format = 'CSV', structure = 'x UInt32, s String')"
compare t_s3_collection "s3(s3_conn, filename = '${CLICKHOUSE_DATABASE}/a.csv', format = 'CSV', structure = 'x UInt32, s String')"

echo "--- the engine table holds its named collection"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${collection}" 2>&1 | grep -o -m1 "NAMED_COLLECTION_IS_USED"

echo "--- the definitions after the tables are attached again"
reattach=""
for table in $($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"); do
    reattach+="DETACH TABLE ${table}; ATTACH TABLE ${table}; "
done
$CLICKHOUSE_CLIENT --url_base 'http://127.0.0.1:1/' --s3_base "${s3_dir}/" -q "${reattach}"
show_tables
