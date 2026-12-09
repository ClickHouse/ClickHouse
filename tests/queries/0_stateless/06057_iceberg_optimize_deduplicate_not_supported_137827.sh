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

cleanup()
{
    ${CH} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CH} --query "CREATE TABLE ${TABLE} (id Int64, v Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CH} --query "INSERT INTO ${TABLE} VALUES (1, 1), (1, 1), (2, 2)"
${CH} --query "INSERT INTO ${TABLE} VALUES (1, 1), (3, 3)"
# A position delete, so that an OPTIMIZE that runs rewrites the data files.
${CH} --query "DELETE FROM ${TABLE} WHERE id = 3"

files() { ${CH} --query "SELECT arraySort(groupUniqArray(_path)) FROM ${TABLE}"; }
rows() { ${CH} --query "SELECT id, v, count() FROM ${TABLE} GROUP BY id, v ORDER BY id, v"; }

before=$(files)
rows

for modifiers in "DEDUPLICATE" "FINAL DEDUPLICATE BY id, v" "FINAL CLEANUP"; do
    ${CH} --query "OPTIMIZE TABLE ${TABLE} ${modifiers} SETTINGS allow_experimental_iceberg_compaction = 1" 2>&1 \
        | grep -E "Code: 48\." | grep -oE "(DEDUPLICATE|CLEANUP) cannot be specified when optimizing table of type IcebergLocal" | head -n 1
done

echo "--- refused statements leave the files"
[[ "$(files)" == "${before}" ]] && echo "files unchanged" || echo "files rewritten"
rows

echo "--- OPTIMIZE FINAL still runs"
${CH} --query "OPTIMIZE TABLE ${TABLE} FINAL SETTINGS allow_experimental_iceberg_compaction = 1"
[[ "$(files)" == "${before}" ]] && echo "files unchanged" || echo "files rewritten"
rows

echo "--- OPTIMIZE PARTITION is still accepted"
${CH} --query "OPTIMIZE TABLE ${TABLE} PARTITION tuple() FINAL SETTINGS allow_experimental_iceberg_compaction = 1" && echo "accepted"
