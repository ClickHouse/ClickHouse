#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: HDFS and Iceberg are not in the fast test build
# Tag no-replicated-database: a named collection exists only on the server that created it, so other replicas cannot create the tables

# A key-value argument that the HDFS or Local configuration does not read is rejected in the named collection form,
# unless `throw_on_unknown_storage_setting` is disabled.
# Keys stored in the collection itself are not checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
P="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_"

# A table left detached (e.g. by a killed ATTACH) does not keep its named collection from being dropped,
# so `t_as` is attached back first. Its DROP is not ignored, so that the collections can be dropped.
cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "
        SET ast_fuzzer_any_query = 0;
        ATTACH TABLE IF NOT EXISTS t_as;
        DROP TABLE IF EXISTS t_hdfs; DROP TABLE IF EXISTS t_as SETTINGS ignore_drop_queries_probability = 0; DROP TABLE IF EXISTS t_local;
    " && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS ${NC}_hdfs; DROP NAMED COLLECTION IF EXISTS ${NC}_local"
    rm -rf "${P}"*
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -q "
CREATE NAMED COLLECTION ${NC}_hdfs AS url = 'hdfs://localhost:12222/a.tsv', format = 'TSV', structure = 'x UInt32', stray_key = 'kept';
CREATE NAMED COLLECTION ${NC}_local AS path = '${P}none', format = 'Parquet', structure = 'x Int32', stray_key = 'kept';
"

# Prints only the "Unexpected key" part of the error of a query that must fail.
function expect_unexpected_key()
{
    local key=$1 query=$2
    if output=$(${CLICKHOUSE_CLIENT} -q "SET ast_fuzzer_any_query = 0; $query" 2>&1); then
        echo "Expected a refusal: $query"
    fi
    echo "$output" | grep -o "Unexpected key \`$key\` in named collection" | head -1
}

echo "-- hdfs"
expect_unexpected_key foo_bar "DESCRIBE TABLE hdfs(${NC}_hdfs, foo_bar = 'x')"
expect_unexpected_key formt "DESCRIBE TABLE hdfs(${NC}_hdfs, formt = 'CSV')"
expect_unexpected_key Structure "DESCRIBE TABLE hdfs(${NC}_hdfs, Structure = 'y UInt8')"
expect_unexpected_key foo_bar "DESCRIBE TABLE icebergHDFS(${NC}_hdfs, foo_bar = 'x')"
expect_unexpected_key formt "CREATE TABLE t_hdfs (x UInt32) ENGINE = HDFS(${NC}_hdfs, formt = 'CSV')"
expect_unexpected_key foo_bar "CREATE TABLE t_as AS hdfs(${NC}_hdfs, foo_bar = 'x')"

echo "-- local"
expect_unexpected_key foo_bar "DESCRIBE TABLE icebergLocal(${NC}_local, foo_bar = 'x')"
expect_unexpected_key filename "DESCRIBE TABLE icebergLocal(${NC}_local, filename = 'x')"
expect_unexpected_key foo_bar "CREATE TABLE t_local (x Int32) ENGINE = IcebergLocal(${NC}_local, foo_bar = 'x')"

echo "-- the keys the configurations read are accepted, a key stored in the collection is not checked"
${CLICKHOUSE_CLIENT} -q "DESCRIBE TABLE hdfs(${NC}_hdfs)"
${CLICKHOUSE_CLIENT} -q "DESCRIBE TABLE hdfs(${NC}_hdfs, url = 'hdfs://localhost:12222/b.tsv', filename = 'c.tsv', format = 'CSV', compression_method = 'none', structure = 'y UInt8')"
${CLICKHOUSE_CLIENT} -q "DESCRIBE TABLE hdfs(${NC}_hdfs, compression = 'gzip')"
${CLICKHOUSE_CLIENT} -q "DESCRIBE TABLE icebergLocal(${NC}_local, path = '${P}other', format = 'Parquet', structure = 'y Int32')"

echo "-- throw_on_unknown_storage_setting = 0 ignores an unknown key, also through compatibility"
${CLICKHOUSE_CLIENT} -q "DESCRIBE TABLE hdfs(${NC}_hdfs, foo_bar = 'x')" 2>&1 | grep -o "Set \`throw_on_unknown_storage_setting = 0\` to ignore it. (BAD_ARGUMENTS)" | head -1
${CLICKHOUSE_CLIENT} --send_logs_level=error --throw_on_unknown_storage_setting 0 -q "DESCRIBE TABLE hdfs(${NC}_hdfs, foo_bar = 'x')"
${CLICKHOUSE_CLIENT} --send_logs_level=warning --throw_on_unknown_storage_setting 0 -q "DESCRIBE TABLE hdfs(${NC}_hdfs, foo_bar = 'x') FORMAT Null" 2>&1 \
    | grep -o "Ignoring unknown key \`foo_bar\` passed over named collection" | head -1
${CLICKHOUSE_CLIENT} --send_logs_level=error --throw_on_unknown_storage_setting 0 --ast_fuzzer_any_query 0 -q "CREATE TABLE t_hdfs (x UInt32) ENGINE = HDFS(${NC}_hdfs, formt = 'CSV'); DROP TABLE t_hdfs"
${CLICKHOUSE_CLIENT} --send_logs_level=error --compatibility 26.9 -q "DESCRIBE TABLE icebergLocal(${NC}_local, foo_bar = 'x')"

echo "-- a stored definition keeps loading with such a key, also from a table function"
${CLICKHOUSE_CLIENT} --send_logs_level=error --throw_on_unknown_storage_setting 0 --ast_fuzzer_any_query 0 -q "CREATE TABLE t_as (x UInt32) AS hdfs(${NC}_hdfs, foo_bar = 'x')"
${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0 -q "DETACH TABLE t_as; ATTACH TABLE t_as; DESCRIBE TABLE t_as"
