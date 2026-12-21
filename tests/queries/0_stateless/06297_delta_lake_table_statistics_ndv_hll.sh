#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# $1: table, $2: queries.
run()
{
    ${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --allow_delta_lake_create_table=1 \
        --delta_lake_write_table_statistics_ndv=1 --max_insert_threads=1 \
        --path "${WORK_DIR}/local" \
        -q "CREATE TABLE IF NOT EXISTS $1 (id Int64, s String, d Date, n Nullable(Int32)) ENGINE = DeltaLakeLocal('${WORK_DIR}/$1', Parquet); $2" -- --user_files_path="${WORK_DIR}"
}

# $1: table, $2: the protocol action of its first commit.
create()
{
    run "$1" "SELECT 1" > /dev/null
    sed -i "s/^{\"protocol\":.*$/{\"protocol\":$2}/" "${WORK_DIR}/$1/_delta_log/00000000000000000000.json"
}

create_with_domain_metadata()
{
    create "$1" '{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["invariants","domainMetadata"]}'
}

values()
{
    echo "SELECT number, toString(number % $3), toDate('2020-01-01') + number % 30, if(number % 3 = 0, NULL, toInt32(number % 7))
        FROM numbers($1, $2)"
}

# $1: table. Prints the version of the statistics and, for each column, whether its NDV is within 5% of the exact one.
stats()
{
    run "$1" "
        WITH
            (SELECT map('id', uniqExact(id), 's', uniqExact(s), 'd', uniqExact(d), 'n', uniqExact(n)) FROM $1) AS exact,
            (SELECT JSONExtractString(json, 'domainMetadata', 'configuration') FROM file('${WORK_DIR}/$1/_delta_log/*.json', 'JSONAsString')
                WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'
                ORDER BY _file DESC LIMIT 1) AS statistics
        SELECT if(ifNull(statistics, '') = '', 'no statistics', 'version ' || JSONExtractString(statistics, 'snapshotVersion') || ': '
            || arrayStringConcat(arrayMap(x -> x.1 || ':' || if(
                    abs(toInt64(JSONExtractUInt(x.2, 'ndv')) - toInt64(exact[x.1])) <= greatest(1, exact[x.1] * 0.05),
                    'ok',
                    JSONExtractString(x.2, 'ndv') || '/' || toString(exact[x.1])),
                JSONExtractKeysAndValuesRaw(statistics, 'columns')), ' '))"
}

# $1: table. Prints the blobs of its statistics files.
blobs()
{
    run "$1" "
        SELECT blob_type, count(), countIf(toUInt64OrZero(properties['ndv']) > 0)
        FROM file('${WORK_DIR}/$1/_clickhouse_statistics/*.puffin', PuffinMetadata)
        GROUP BY blob_type"
}

echo "two inserts union their sketches"
create_with_domain_metadata t_insert
run t_insert "INSERT INTO t_insert $(values 0 10000 100)"
run t_insert "INSERT INTO t_insert $(values 5000 10000 150)"
stats t_insert
ls "${WORK_DIR}/t_insert/_clickhouse_statistics" | wc -l
blobs t_insert

echo "no statistics without the domainMetadata writer feature"
create t_no_feature '{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["invariants"]}'
run t_no_feature "INSERT INTO t_no_feature $(values 0 1000 10); SELECT count() FROM t_no_feature"
stats t_no_feature

echo "an insert with the setting off leaves the statistics of an older version, and the next insert writes none"
create_with_domain_metadata t_off
run t_off "INSERT INTO t_off $(values 0 1000 10)"
run t_off "INSERT INTO t_off $(values 1000 1000 20) SETTINGS delta_lake_write_table_statistics_ndv = 0"
run t_off "INSERT INTO t_off $(values 2000 1000 30)"
run t_off "SELECT JSONExtractString(JSONExtractString(json, 'domainMetadata', 'configuration'), 'snapshotVersion')
    FROM file('${WORK_DIR}/t_off/_delta_log/*.json', 'JSONAsString')
    WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'"

echo "a partitioned table"
create_with_domain_metadata t_partitioned
sed -i 's/"partitionColumns":\[\]/"partitionColumns":["d"]/' "${WORK_DIR}/t_partitioned/_delta_log/00000000000000000000.json"
run t_partitioned "INSERT INTO t_partitioned $(values 0 1000 10)"
run t_partitioned "INSERT INTO t_partitioned $(values 500 1000 20)"
stats t_partitioned
ls -d "${WORK_DIR}"/t_partitioned/d=* | wc -l

echo "empty strings are counted"
create_with_domain_metadata t_empty
run t_empty "INSERT INTO t_empty SELECT number, ['', 'x', 'y'][number % 3 + 1], toDate('2020-01-01'), NULL FROM numbers(10)"
run t_empty "
    SELECT uniqExact(s) FROM t_empty;
    SELECT JSONExtractUInt(JSONExtractString(json, 'domainMetadata', 'configuration'), 'columns', 's', 'ndv')
    FROM file('${WORK_DIR}/t_empty/_delta_log/*.json', 'JSONAsString')
    WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'"
