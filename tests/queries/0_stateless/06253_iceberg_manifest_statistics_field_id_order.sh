#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

PREFIX="t_${CLICKHOUSE_DATABASE}_field_id_order"
ROOT="${USER_FILES_PATH}/${PREFIX}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${PREFIX}_merged; DROP TABLE IF EXISTS ${PREFIX}_gaps" >/dev/null 2>&1
    rm -rf "${ROOT}"
}
trap cleanup EXIT

# The data manifests of the current snapshot.
data_manifests()
{
    local metadata
    metadata=$(find "$1/metadata" -maxdepth 1 -name 'v*.metadata.json' -type f | sort -V | tail -1)
    local manifest_list
    manifest_list=$(${CLICKHOUSE_CLIENT} --query "
        SELECT '$1/metadata/' || splitByChar('/', JSONExtractString(snapshot, 'manifest-list'))[-1]
        FROM file('${metadata}', JSONAsString, 'json String')
        ARRAY JOIN JSONExtractArrayRaw(json, 'snapshots') AS snapshot
        WHERE JSONExtractInt(snapshot, 'snapshot-id') = JSONExtractInt(json, 'current-snapshot-id')")
    ${CLICKHOUSE_CLIENT} --query "
        SELECT '$1/metadata/' || splitByChar('/', manifest_path)[-1]
        FROM file('${manifest_list}', Avro)
        WHERE content = 0
        ORDER BY manifest_path"
}

# The field ids of the statistics of every entry, in the order the manifest lists them.
describe_statistics()
{
    for manifest in $(data_manifests "$1"); do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT
                status,
                sequence_number,
                arrayMap(x -> x.1, tupleElement(data_file, 'column_sizes')) AS column_sizes,
                arrayMap(x -> x.1, tupleElement(data_file, 'value_counts')) AS value_counts,
                arrayMap(x -> x.1, tupleElement(data_file, 'null_value_counts')) AS null_value_counts,
                arrayMap(x -> x.1, tupleElement(data_file, 'lower_bounds')) AS lower_bounds,
                arrayMap(x -> x.1, tupleElement(data_file, 'upper_bounds')) AS upper_bounds
            FROM file('${manifest}', Avro)
            ORDER BY sequence_number NULLS LAST"
    done
}

echo '--- a merged manifest lists the statistics of every entry by ascending field id'
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${PREFIX}_merged (c1 Int64, c2 Int64, c3 Int64)
    ENGINE = IcebergLocal('${ROOT}/merged/', 'Parquet')"
for i in 1 2 3 4; do
    ${CLICKHOUSE_CLIENT} --iceberg_insert_merge_manifests=1 --iceberg_insert_manifest_min_count_to_merge=2 \
        --query "INSERT INTO ${PREFIX}_merged VALUES (${i}, ${i}0, ${i}00)"
done
describe_statistics "${ROOT}/merged"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${PREFIX}_merged ORDER BY c1"

echo '--- statistics of a data file with non-consecutive field ids'
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${PREFIX}_gaps (a Int64, arr Array(Int64), c Int64, d Int64)
    ENGINE = IcebergLocal('${ROOT}/gaps/', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO ${PREFIX}_gaps SELECT number, [number], number + 10, number + 100 FROM numbers(10)"
for manifest in $(data_manifests "${ROOT}/gaps"); do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT arrayMap(x -> x.1, tupleElement(data_file, 'lower_bounds')), arrayMap(x -> x.1, tupleElement(data_file, 'upper_bounds'))
        FROM file('${manifest}', Avro)"
done
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_gaps_minmax" --query "
    SELECT min(a), max(a), min(c), max(c), min(d), max(d) FROM ${PREFIX}_gaps SETTINGS optimize_min_max_from_files = 1"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM ${PREFIX}_gaps WHERE c = 15 SETTINGS use_iceberg_partition_pruning = 1"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM ${PREFIX}_gaps WHERE d = 105 SETTINGS use_iceberg_partition_pruning = 1"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_gaps_c" --query "
    SELECT count() FROM ${PREFIX}_gaps WHERE c = 1000 SETTINGS use_iceberg_partition_pruning = 1, use_query_condition_cache = 0"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_gaps_d" --query "
    SELECT count() FROM ${PREFIX}_gaps WHERE d = 1000 SETTINGS use_iceberg_partition_pruning = 1, use_query_condition_cache = 0"

echo '--- statistics listed by descending field id, as merged manifests of earlier versions list them'
DESC="${ROOT}/warehouse/descending_statistics"
# Written by an earlier version with manifest merging on: its merged manifest lists the first file's statistics by descending id.
mkdir -p "${ROOT}/warehouse" && cp -r "${CUR_DIR}/data_iceberg/descending_statistics" "${DESC}"
describe_statistics "${DESC}"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM icebergLocal('${DESC}/') ORDER BY a"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_desc_minmax" --query "
    SELECT min(a), max(a), min(b), max(b), min(c), max(c) FROM icebergLocal('${DESC}/')
    SETTINGS optimize_min_max_from_files = 1"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_desc_a" --query "
    SELECT count() FROM icebergLocal('${DESC}/') WHERE a = 2
    SETTINGS use_iceberg_partition_pruning = 1, use_query_condition_cache = 0"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_desc_b" --query "
    SELECT count() FROM icebergLocal('${DESC}/') WHERE b = 20
    SETTINGS use_iceberg_partition_pruning = 1, use_query_condition_cache = 0"

echo '--- statistics listed in neither order, as iceberg-rust and iceberg-go list them'
SHUF="${ROOT}/warehouse/shuffled_statistics"
# Written by ClickHouse, then its manifest rewritten with each statistics map in another order.
cp -r "${CUR_DIR}/data_iceberg/shuffled_statistics" "${SHUF}"
describe_statistics "${SHUF}"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM icebergLocal('${SHUF}/') ORDER BY a"
${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_shuf_minmax" --query "
    SELECT min(a), max(a), min(b), max(b), min(c), max(c) FROM icebergLocal('${SHUF}/')
    SETTINGS optimize_min_max_from_files = 1"
for column in a b c; do
    ${CLICKHOUSE_CLIENT} --query_id="${CLICKHOUSE_DATABASE}_shuf_${column}" --query "
        SELECT count() FROM icebergLocal('${SHUF}/') WHERE ${column} = 1000
        SETTINGS use_iceberg_partition_pruning = 1, use_query_condition_cache = 0"
done

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT
        substring(query_id, length('${CLICKHOUSE_DATABASE}') + 1),
        ProfileEvents['IcebergMinMaxIndexPrunedFiles'],
        ProfileEvents['IcebergMinMaxOptimizationApplied']
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND query_id IN ('${CLICKHOUSE_DATABASE}_gaps_minmax', '${CLICKHOUSE_DATABASE}_gaps_c', '${CLICKHOUSE_DATABASE}_gaps_d',
            '${CLICKHOUSE_DATABASE}_desc_minmax', '${CLICKHOUSE_DATABASE}_desc_a', '${CLICKHOUSE_DATABASE}_desc_b',
            '${CLICKHOUSE_DATABASE}_shuf_minmax', '${CLICKHOUSE_DATABASE}_shuf_a', '${CLICKHOUSE_DATABASE}_shuf_b',
            '${CLICKHOUSE_DATABASE}_shuf_c')
    ORDER BY query_id"
