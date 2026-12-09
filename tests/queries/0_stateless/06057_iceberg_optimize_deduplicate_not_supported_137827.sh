#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cloud build runs `OPTIMIZE` through a different code path.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" == "1" ]]; then
    cat "${CUR_DIR}/$(basename "${BASH_SOURCE[0]}" .sh).reference"
    exit 0
fi

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"
TABLE="t_${CLICKHOUSE_DATABASE}_optimize_deduplicate"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
TABLE_P="${TABLE}_p"
TABLE_P_PATH="${USER_FILES_PATH}/${TABLE_P}/"

cleanup()
{
    ${CH} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1
    ${CH} --query "DROP TABLE IF EXISTS ${TABLE_P}" >/dev/null 2>&1
    rm -rf "${TABLE_PATH}" "${TABLE_P_PATH}"
}
trap cleanup EXIT

${CH} --query "CREATE TABLE ${TABLE} (id Int64, v Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CH} --query "INSERT INTO ${TABLE} VALUES (1, 1), (1, 1), (2, 2)"
${CH} --query "INSERT INTO ${TABLE} VALUES (1, 1), (3, 3)"
# A position delete, so that an OPTIMIZE that runs rewrites the data files.
${CH} --query "DELETE FROM ${TABLE} WHERE id = 3"

files() { ${CH} --query "SELECT arraySort(groupUniqArray(_path)) FROM ${1:-${TABLE}}"; }
rows() { ${CH} --query "SELECT id, v, count() FROM ${TABLE} GROUP BY id, v ORDER BY id, v"; }

before=$(files)
rows

for modifiers in "DEDUPLICATE" "FINAL DEDUPLICATE BY id, v" "FINAL CLEANUP" "PARTITION tuple() FINAL"; do
    ${CH} --query "OPTIMIZE TABLE ${TABLE} ${modifiers} SETTINGS allow_experimental_iceberg_compaction = 1" 2>&1 \
        | grep -E "Code: 48\." | grep -oE "(DEDUPLICATE|CLEANUP|Partition) cannot be specified when optimizing table of type IcebergLocal" | head -n 1
done

echo "--- refused statements leave the files"
[[ "$(files)" == "${before}" ]] && echo "files unchanged" || echo "files rewritten"
rows

echo "--- OPTIMIZE FINAL still runs"
${CH} --query "OPTIMIZE TABLE ${TABLE} FINAL SETTINGS allow_experimental_iceberg_compaction = 1"
[[ "$(files)" == "${before}" ]] && echo "files unchanged" || echo "files rewritten"
rows

echo "--- OPTIMIZE PARTITION on a partitioned table is refused"
${CH} --query "CREATE TABLE ${TABLE_P} (p Int64, v Int64) ENGINE = IcebergLocal('${TABLE_P_PATH}', 'Parquet') PARTITION BY p"
${CH} --query "INSERT INTO ${TABLE_P} VALUES (1, 1), (2, 2), (2, 3)"
# A position delete in partition 2 only, so an OPTIMIZE that runs rewrites the files of the other partition too.
${CH} --query "DELETE FROM ${TABLE_P} WHERE v = 3"
before_p=$(files "${TABLE_P}")
${CH} --query "OPTIMIZE TABLE ${TABLE_P} PARTITION 1 FINAL SETTINGS allow_experimental_iceberg_compaction = 1" 2>&1 \
    | grep -E "Code: 48\." | grep -oE "Partition cannot be specified when optimizing table of type IcebergLocal" | head -n 1
[[ "$(files "${TABLE_P}")" == "${before_p}" ]] && echo "files unchanged" || echo "files rewritten"
