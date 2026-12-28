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

# $1: table, $2: its columns, $3: queries.
run()
{
    ${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --allow_delta_lake_create_table=1 \
        --delta_lake_write_table_statistics_ndv=1 --max_insert_threads=1 \
        --path "${WORK_DIR}/local" \
        -q "CREATE TABLE IF NOT EXISTS $1 ($2) ENGINE = DeltaLakeLocal('${WORK_DIR}/$1', Parquet); $3" -- --user_files_path="${WORK_DIR}"
}

# $1: table, $2: its columns.
create()
{
    run "$1" "$2" "SELECT 1" > /dev/null
    sed -i 's/^{"protocol":.*$/{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["invariants","domainMetadata"]}}/' \
        "${WORK_DIR}/$1/_delta_log/00000000000000000000.json"
}

# $1: table, $2: the configuration of its statistics, committed as version 1.
commit_statistics()
{
    run "$1" "x Int32" "
        INSERT INTO FUNCTION file('${WORK_DIR}/$1/_delta_log/00000000000000000001.json', RawBLOB)
        SELECT '{\"domainMetadata\":{\"domain\":\"clickhouse.tableStatistics\",\"configuration\":' || toJSONString('$2') || ',\"removed\":false}}\n'"
}

# $1: table. Prints the snapshot versions of its statistics.
statistics_versions()
{
    run "$1" "x Int32" "
        SELECT JSONExtractString(JSONExtractString(json, 'domainMetadata', 'configuration'), 'snapshotVersion')
        FROM file('${WORK_DIR}/$1/_delta_log/*.json', 'JSONAsString')
        WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'
        ORDER BY _file"
}

# $1: table, $2: the SQL expression of the HLL sketch in the statistics of its version 1.
insert_after_malformed_sketch()
{
    create "$1" "x Int32"
    commit_statistics "$1" '{"version":1,"snapshotVersion":1,"statisticsFile":"_clickhouse_statistics/bad.puffin","columns":{"x":{"fieldId":0,"ndv":0}}}'
    mkdir -p "${WORK_DIR}/$1/_clickhouse_statistics"
    run "$1" "x Int32" "
        INSERT INTO FUNCTION file('${WORK_DIR}/$1/_clickhouse_statistics/bad.puffin', RawBLOB)
        WITH
            $2 AS blob,
            '{\"blobs\":[{\"type\":\"apache-datasketches-hll-v1\",\"fields\":[0],\"snapshot-id\":1,\"sequence-number\":1,\"offset\":4,\"length\":' || toString(length(blob)) || '}]}' AS footer
        SELECT concat('PFA1', blob, 'PFA1', footer, reverse(unhex(leftPad(hex(toUInt32(length(footer))), 8, '0'))), unhex('00000000'), 'PFA1')"
    run "$1" "x Int32" "INSERT INTO $1 VALUES (1); SELECT count() FROM $1"
    statistics_versions "$1"
}

echo "a malformed HLL sketch of the parent statistics is skipped"
# An array of 8-bit registers with an auxiliary entry, which only an array of 4-bit registers may have.
insert_after_malformed_sketch t_bad_sketch \
    "concat(unhex('0a0107040308000a'), repeat(char(0), 28), unhex('01000000'), repeat(char(0), 16), unhex('00000040'))"

echo "an array of 4-bit registers with an auxiliary marker but without auxiliary entries is skipped"
insert_after_malformed_sketch t_missing_aux \
    "concat(unhex('0a01070c00080002'), repeat(char(0), 24), unhex('ff0f0000'), repeat(char(0), 4), unhex('0f'), repeat(char(0), 2047))"

echo "an HLL sketch with an invalid number of registers is skipped"
insert_after_malformed_sketch t_bad_lg_k \
    "concat(unhex('0a0107ff00080002'), repeat(char(0), 2080))"

echo "an HLL sketch with a repeated auxiliary register is skipped"
insert_after_malformed_sketch t_duplicate_aux \
    "concat(unhex('0a01070c0d080002'), repeat(char(0), 24), unhex('01000000ff0f0000'), repeat(unhex('ff'), 2047), unhex('0f'),
        arrayStringConcat(arrayMap(i -> reverse(unhex(leftPad(hex(toUInt32(bitOr(bitShiftLeft(toUInt32(15), 26), i))), 8, '0'))), range(4094))),
        unhex('fd0f0040'))"

echo "a statistics file outside of the statistics directory is neither read nor removed"
create t_victim "x Int32"
create t_traversal "x Int32"
commit_statistics t_traversal '{"version":1,"snapshotVersion":0,"statisticsFile":"../t_victim/_delta_log/00000000000000000000.json","columns":{}}'
run t_traversal "x Int32" "INSERT INTO t_traversal VALUES (1); SELECT count() FROM t_traversal"
statistics_versions t_traversal
test -f "${WORK_DIR}/t_victim/_delta_log/00000000000000000000.json" && echo "the log of the other table is intact"

echo "an empty string in a nullable partition column is stored and counted as NULL"
create t_partition "x Int32, p Nullable(String)"
sed -i 's/"partitionColumns":\[\]/"partitionColumns":["p"]/' "${WORK_DIR}/t_partition/_delta_log/00000000000000000000.json"
run t_partition "x Int32, p Nullable(String)" "
    INSERT INTO t_partition VALUES (1, ''), (2, NULL), (3, 'a'), (4, '');
    SELECT uniqExact(p), countIf(isNull(p)) FROM t_partition;
    SELECT JSONExtractUInt(JSONExtractString(json, 'domainMetadata', 'configuration'), 'columns', 'p', 'ndv')
    FROM file('${WORK_DIR}/t_partition/_delta_log/*.json', 'JSONAsString')
    WHERE JSONExtractString(json, 'domainMetadata', 'domain') = 'clickhouse.tableStatistics'"
