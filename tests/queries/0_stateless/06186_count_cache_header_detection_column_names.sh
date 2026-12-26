#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the s3 and url cases need MinIO

# The cached row count of a file with a header must not be reused by a read whose column names decide differently
# whether the first row is that header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}"_*' EXIT

# `count()` uses the cache only with `optimize_count_from_files` and `optimize_trivial_count_query`,
# which the runner turns off at random.
SETTINGS="use_cache_for_count_from_files = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1, schema_inference_use_cache_for_file = 1, input_format_csv_detect_header = 1, input_format_tsv_detect_header = 1, input_format_custom_detect_header = 1"
STRUCTURE="'c1 String, c2 String'"

# The file is aged with `touch -d`, because a cache entry is dropped when the file is not older than the entry.
make_file()
{
    printf "$2" > "$1"
    touch -d '2020-01-01' "$1"
}

cache_entry()
{
    echo "SELECT schema IS NOT NULL, number_of_rows FROM system.schema_inference_cache WHERE endsWith(source, '$(basename "$1")')"
}

# check <format> <file content>: `count()` with names that do not match the header, then with the inferred ones that do,
# and the other way round, each order with its own file. The source keeps one cache entry, with the count of the last read.
check()
{
    local format=$1 explicit_first="${DATA_FILE}_$1_explicit_first" inferred_first="${DATA_FILE}_$1_inferred_first"
    make_file "${explicit_first}" "$2"
    make_file "${inferred_first}" "$2"
    echo "-- ${format}"
    ${CLICKHOUSE_LOCAL} -m --query "
    SELECT count() FROM file('${explicit_first}', '${format}', ${STRUCTURE}) SETTINGS ${SETTINGS};
    SELECT count() FROM file('${explicit_first}', '${format}') SETTINGS ${SETTINGS};
    SELECT count() FROM (SELECT * FROM file('${explicit_first}', '${format}')) SETTINGS ${SETTINGS};
    $(cache_entry "${explicit_first}");"
    ${CLICKHOUSE_LOCAL} -m --query "
    SELECT count() FROM file('${inferred_first}', '${format}') SETTINGS ${SETTINGS};
    SELECT count() FROM file('${inferred_first}', '${format}', ${STRUCTURE}) SETTINGS ${SETTINGS};
    $(cache_entry "${inferred_first}");"
}

check CSV 'a,b\n1,2\n3,4\n'
check TSV 'a\tb\n1\t2\n3\t4\n'
check TSVRaw 'a\tb\n1\t2\n3\t4\n'
check CustomSeparated 'a\tb\n1\t2\n3\t4\n'

echo "-- the count is read from the cache"
FILE="${DATA_FILE}_hits.csv"
make_file "${FILE}" 'a,b\n1,2\n3,4\n'
${CLICKHOUSE_LOCAL} -m --query "
SELECT count() FROM file('${FILE}', 'CSV', ${STRUCTURE}) SETTINGS ${SETTINGS} FORMAT Null;
SELECT count() FROM file('${FILE}', 'CSV') SETTINGS ${SETTINGS} FORMAT Null;
CREATE TEMPORARY TABLE hits AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
SELECT count() FROM file('${FILE}', 'CSV') SETTINGS ${SETTINGS};
SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits);"

echo "-- names that join into the same string"
FILE="${DATA_FILE}_joined.csv"
make_file "${FILE}" 'ab,c\n1,2\n3,4\n'
${CLICKHOUSE_LOCAL} -m --query "
SELECT count() FROM file('${FILE}', 'CSV', 'a String, bc String') SETTINGS ${SETTINGS};
SELECT count() FROM file('${FILE}', 'CSV') SETTINGS ${SETTINGS};"

echo "-- a flattened Tuple header is a header only if a Tuple is read from separate fields"
FILE="${DATA_FILE}_tuple.csv"
make_file "${FILE}" 't.a,t.b\n1,2\n3,4\n'
${CLICKHOUSE_LOCAL} -m --query "
SELECT count() FROM file('${FILE}', 'CSV', 't Tuple(a String, b String)') SETTINGS ${SETTINGS};
SELECT count() FROM file('${FILE}', 'CSV', 't Tuple(a String, b String)') SETTINGS ${SETTINGS}, input_format_csv_deserialize_separate_columns_into_tuple = 0;
SELECT count() FROM file('${FILE}', 'CSV', 't Tuple(a String, b String)') SETTINGS ${SETTINGS};
CREATE TEMPORARY TABLE hits AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
SELECT count() FROM file('${FILE}', 'CSV', 't Tuple(a String, b String)') SETTINGS ${SETTINGS};
SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits);"

echo "-- without header detection the names are not compared"
FILE="${DATA_FILE}_no_detect.csv"
make_file "${FILE}" 'a,b\n1,2\n3,4\n'
# Not `c1, c2`: those are the names inferred without header detection.
${CLICKHOUSE_LOCAL} -m --query "
SELECT count() FROM file('${FILE}', 'CSV', 'x String, y String') SETTINGS ${SETTINGS}, input_format_csv_detect_header = 0;
CREATE TEMPORARY TABLE hits AS SELECT sum(value) AS value FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits';
SELECT count() FROM file('${FILE}', 'CSV') SETTINGS ${SETTINGS}, input_format_csv_detect_header = 0;
SELECT (SELECT sum(value) FROM system.events WHERE event = 'SchemaInferenceCacheNumRowsHits') - (SELECT value FROM hits);
SELECT count() FROM system.schema_inference_cache WHERE endsWith(source, '$(basename "${FILE}")') AND number_of_rows IS NOT NULL;"

echo "-- s3 and url"
S3_URL="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
REMOTE_SETTINGS="use_cache_for_count_from_files = 1, optimize_count_from_files = 1, optimize_trivial_count_query = 1, schema_inference_use_cache_for_s3 = 1, schema_inference_use_cache_for_url = 1, input_format_csv_detect_header = 1"
for i in 1 2; do
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION s3('${S3_URL}_${i}.csv', 'test', 'testtest', 'CSVWithNames', 'a UInt64, b UInt64') SELECT number, number FROM numbers(2) SETTINGS s3_truncate_on_insert = 1"
done
# The objects must be older than the cache entries, in whole seconds.
sleep 1

${CLICKHOUSE_CLIENT} -m --query "
SELECT count() FROM s3('${S3_URL}_1.csv', 'test', 'testtest', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM s3('${S3_URL}_1.csv', 'test', 'testtest', 'CSV') SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM s3('${S3_URL}_2.csv', 'test', 'testtest', 'CSV') SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM s3('${S3_URL}_2.csv', 'test', 'testtest', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM url('${S3_URL}_1.csv', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM url('${S3_URL}_1.csv', 'CSV') SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM url('${S3_URL}_2.csv', 'CSV') SETTINGS ${REMOTE_SETTINGS};
SELECT count() FROM url('${S3_URL}_2.csv', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS};"

echo "-- s3 and url: a read with the same names takes the count from the cache"
${CLICKHOUSE_CLIENT} --log_comment="06186_s3_hit" --query "SELECT count() FROM s3('${S3_URL}_2.csv', 'test', 'testtest', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS}"
${CLICKHOUSE_CLIENT} --log_comment="06186_url_hit" --query "SELECT count() FROM url('${S3_URL}_2.csv', 'CSV', ${STRUCTURE}) SETTINGS ${REMOTE_SETTINGS}"

# Summed over the subqueries of the read, in case it runs on parallel replicas.
num_rows_hit()
{
    echo "SELECT sum(ProfileEvents['SchemaInferenceCacheNumRowsHits']) > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND initial_query_id IN (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '$1')"
}
${CLICKHOUSE_CLIENT} -m --query "
SYSTEM FLUSH LOGS query_log;
$(num_rows_hit 06186_s3_hit);
$(num_rows_hit 06186_url_hit);"
