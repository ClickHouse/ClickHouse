#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).
# Tag no-replicated-database: IcebergLocal in non-replicated; TRUNCATE TABLE runs on every replica on the same table path.

# `TRUNCATE` of an Iceberg table without a catalog adds one `DELETE` snapshot.
# The earlier snapshots stay readable, and the next writer builds on the truncate snapshot.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_truncate"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}" ||:
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

SETTINGS="allow_insert_into_iceberg = 1"
STALENESS="iceberg_metadata_staleness_ms = 600000"

# The second column has a name shaped like a credential in a URI.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id Int64, \`c?token=original\` Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} SETTINGS ${SETTINGS} VALUES (1, 10), (2, 20), (3, 30)"
# The large staleness window caches the latest metadata version before the truncate.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} SETTINGS ${STALENESS}"

${CLICKHOUSE_CLIENT} --query "TRUNCATE TABLE ${TABLE} SETTINGS ${SETTINGS}"

# The metadata file written by the truncate keeps the column names as is.
echo "columns after truncate"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache 0 --query "DESCRIBE TABLE icebergLocal('${TABLE_PATH}')" | cut -f1

# The truncate drops the cached version, so the read sees the empty snapshot inside the same window.
echo "after truncate"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} SETTINGS ${STALENESS}"

${CLICKHOUSE_CLIENT} --query "
    SELECT operation FROM system.iceberg_history
    WHERE database = currentDatabase() AND table = '${TABLE}'
    ORDER BY toString(operation)"

# The truncate snapshot reports what it removed and resets the table-wide totals.
${CLICKHOUSE_CLIENT} --query "
    SELECT
        summary['deleted-records'],
        summary['deleted-data-files'],
        summary['total-records'],
        summary['total-data-files'],
        summary['total-delete-files'],
        summary['total-position-deletes'],
        summary['total-equality-deletes']
    FROM system.iceberg_history
    WHERE database = currentDatabase() AND table = '${TABLE}' AND toString(operation) = 'DELETE'"

echo "rows per snapshot"
for SNAPSHOT in $(${CLICKHOUSE_CLIENT} --query "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}'"); do
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_snapshot_id = ${SNAPSHOT}"
done | sort -n

echo "after insert"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} SETTINGS ${SETTINGS} VALUES (4, 40)"
${CLICKHOUSE_CLIENT} --query "SELECT id FROM ${TABLE} ORDER BY id"
