#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro.

# A snapshot ancestry cycle in malformed metadata must be rejected instead of walking it forever:
# `system.iceberg_history` and `OPTIMIZE TABLE` must not hang. https://github.com/ClickHouse/ClickHouse/issues/145890

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

ROOT="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${ROOT:?}"
trap 'rm -rf "${ROOT:?}"' EXIT

IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")

# A snapshot that is its own parent, and two snapshots that are each other's parent.
declare -A FILTERS=(
    [self]='.snapshots[] |= (."parent-snapshot-id" = ."snapshot-id")'
    [pair]='.snapshots[0]."parent-snapshot-id" = .snapshots[1]."snapshot-id"'
)

for cycle in self pair; do
    echo "--- ${cycle}"
    filter=${FILTERS[${cycle}]}
    TABLE="t_cycle"
    TABLE_PATH="${ROOT}/${TABLE}/"
    rm -rf "${TABLE_PATH:?}"

    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
        CREATE TABLE ${TABLE} (x Int) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
        INSERT INTO ${TABLE} VALUES (1);
        INSERT INTO ${TABLE} VALUES (2);"

    iceberg_edit_metadata "${TABLE_PATH}metadata" "${filter}" > /dev/null

    # The cloud build gates `OPTIMIZE` by a member flag instead and may reject it with its own error.
    if ! out=$(${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}" 2>&1); then
        if [ "${IS_CLOUD}" != 1 ] && ! grep -q 'ICEBERG_SPECIFICATION_VIOLATION' <<< "${out}"; then
            echo "${out}"
        fi
    fi

    # `StorageSystemIcebergHistory` swallows a `getHistory` exception, so the broken table has no rows.
    ${CLICKHOUSE_CLIENT} --send_logs_level=fatal --query "
        SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}'"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT x FROM ${TABLE} ORDER BY x;
        DROP TABLE ${TABLE} SYNC;"
done
