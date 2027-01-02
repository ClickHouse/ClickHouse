#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: HDFS and S3 are not in the fast test build
# Tag no-replicated-database: a named collection exists only on the server that created it, so other replicas cannot create the tables

# A table created AS an object storage table function keeps its named collection from being dropped,
# also after DETACH / ATTACH and when the table is loaded by another process.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
data_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0 -q "SET ignore_drop_queries_probability = 0; DROP TABLE IF EXISTS t_hdfs; DROP TABLE IF EXISTS t_s3" \
        && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS ${NC}_hdfs; DROP NAMED COLLECTION IF EXISTS ${NC}_s3"
    rm -rf "${data_dir}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query 0 -m -q "
SET ignore_drop_queries_probability = 0;
CREATE NAMED COLLECTION ${NC}_hdfs AS url = 'hdfs://localhost:12222/a.tsv', format = 'TSV', structure = 'x UInt32';
CREATE NAMED COLLECTION ${NC}_s3 AS url = 'http://localhost:11111/test/a.tsv', format = 'TSV', structure = 'x UInt32';
CREATE TABLE t_hdfs (x UInt32) AS hdfs(${NC}_hdfs);
CREATE TABLE t_s3 (x UInt32) AS s3(${NC}_s3, format = 'CSV');
DROP NAMED COLLECTION ${NC}_hdfs; -- { serverError NAMED_COLLECTION_IS_USED }
DROP NAMED COLLECTION ${NC}_s3; -- { serverError NAMED_COLLECTION_IS_USED }
DETACH TABLE t_hdfs;
ATTACH TABLE t_hdfs;
DROP NAMED COLLECTION ${NC}_hdfs; -- { serverError NAMED_COLLECTION_IS_USED }
DROP TABLE t_hdfs;
DROP TABLE t_s3;
DROP NAMED COLLECTION ${NC}_hdfs;
DROP NAMED COLLECTION ${NC}_s3;
"

echo "-- loaded by another process"
${CLICKHOUSE_LOCAL} --path "${data_dir}" -q "
CREATE NAMED COLLECTION nc AS url = 'hdfs://localhost:12222/a.tsv', format = 'TSV', structure = 'x UInt32';
CREATE TABLE t (x UInt32) AS hdfs(nc);
"
${CLICKHOUSE_LOCAL} --path "${data_dir}" -q "DROP NAMED COLLECTION nc" 2>&1 | grep -o -m1 'NAMED_COLLECTION_IS_USED'
${CLICKHOUSE_LOCAL} --path "${data_dir}" -q "DROP TABLE t; DROP NAMED COLLECTION nc; SELECT count() FROM system.named_collections WHERE name = 'nc'"
