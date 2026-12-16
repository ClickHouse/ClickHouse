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

# $1: table, $2: statements run on it, then settings.
run()
{
    local columns="(id Int64, s String, d Date, n Nullable(Int32))"
    [[ -d "${WORK_DIR}/$1" ]] && columns=""
    ${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --allow_delta_lake_create_table=1 --delta_lake_write_table_statistics_ndv=1 \
        --max_insert_threads=1 "${@:3}" \
        -q "CREATE TABLE $1 ${columns} ENGINE = DeltaLakeLocal('${WORK_DIR}/$1', Parquet); $2" -- --user_files_path="${WORK_DIR}"
}

create_with_domain_metadata()
{
    run "$1" "SELECT 1" > /dev/null
    sed -i 's/"writerFeatures":\["invariants"\]/"writerFeatures":["invariants","domainMetadata"]/' \
        "${WORK_DIR}/$1/_delta_log/00000000000000000000.json"
}

values()
{
    echo "SELECT number, toString(number % $3), toDate('2020-01-01') + number % 30, if(number % 3 = 0, NULL, toInt32(number % 7))
        FROM numbers($1, $2)"
}

# $1: table. Prints the version of the statistics and `column:ndv/exact` for each column.
stats()
{
    run "$1" "
        WITH
            (SELECT map('id', uniqExact(id), 's', uniqExact(s), 'd', uniqExact(d), 'n', uniqExact(n)) FROM $1) AS exact,
            (SELECT JSONExtractString(json, 'domainMetadata', 'configuration') FROM file('${WORK_DIR}/$1/_delta_log/*.json', 'JSONAsString')
                WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'
                ORDER BY _file DESC LIMIT 1) AS statistics
        SELECT if(ifNull(statistics, '') = '', 'no statistics', 'version ' || JSONExtractString(statistics, 'snapshotVersion') || ': ' || arrayStringConcat(
            arrayMap(x -> x.1 || ':' || if(exact[x.1] > 4096,
                toString(abs(toInt64(JSONExtractUInt(x.2, 'ndv')) - toInt64(exact[x.1])) <= exact[x.1] * 0.05),
                JSONExtractString(x.2, 'ndv') || '/' || toString(exact[x.1])),
            JSONExtractKeysAndValuesRaw(statistics, 'columns')), ' '))"
}

echo "two inserts union their sketches"
create_with_domain_metadata t_insert
run t_insert "INSERT INTO t_insert $(values 0 10000 100)"
run t_insert "INSERT INTO t_insert $(values 5000 10000 150)"
stats t_insert
ls "${WORK_DIR}/t_insert/_clickhouse_statistics" | wc -l

echo "a table without the domainMetadata writer feature gets no statistics"
run t_no_feature "INSERT INTO t_no_feature $(values 0 1000 10); SELECT count() FROM t_no_feature"
stats t_no_feature

echo "an insert with the setting off leaves statistics of an older version"
create_with_domain_metadata t_off
run t_off "INSERT INTO t_off $(values 0 1000 10)"
run t_off "INSERT INTO t_off $(values 1000 1000 20) SETTINGS delta_lake_write_table_statistics_ndv = 0"
stats t_off
echo "nor does the next insert write statistics, the table has rows but no statistics of its version"
run t_off "INSERT INTO t_off $(values 2000 1000 30)"
stats t_off

echo "a partitioned table"
run t_partitioned "SELECT 1" > /dev/null
sed -i 's/"writerFeatures":\["invariants"\]/"writerFeatures":["invariants","domainMetadata"]/; s/"partitionColumns":\[\]/"partitionColumns":["d"]/' \
    "${WORK_DIR}/t_partitioned/_delta_log/00000000000000000000.json"
run t_partitioned "INSERT INTO t_partitioned $(values 0 1000 10)"
run t_partitioned "INSERT INTO t_partitioned $(values 500 1000 20)"
stats t_partitioned
ls -d "${WORK_DIR}"/t_partitioned/d=* | wc -l
