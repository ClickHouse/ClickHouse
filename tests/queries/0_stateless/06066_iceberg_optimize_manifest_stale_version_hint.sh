#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro for its metadata

# A stale `version-hint.text` names `v3` while `v4` has been removed and `v5` is the latest committed version.
# `OPTIMIZE TABLE ... MANIFEST` must commit on top of the latest metadata found by a forced lookup, not on top of the
# hinted `v3`: otherwise it publishes an older snapshot as a new version and hides committed rows.
# https://github.com/ClickHouse/ClickHouse/pull/115463#discussion_r4848462847

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "$BASE"
mkdir -p "$BASE"
TABLE_PATH="$BASE/t/"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 -n --query "
    DROP TABLE IF EXISTS t_stale_hint;
    CREATE TABLE t_stale_hint (x Int64) ENGINE = IcebergLocal('$TABLE_PATH') SETTINGS iceberg_use_version_hint = 1;
    INSERT INTO t_stale_hint VALUES (1);
    INSERT INTO t_stale_hint VALUES (2);
    INSERT INTO t_stale_hint VALUES (3);
    INSERT INTO t_stale_hint VALUES (4);
    DROP TABLE t_stale_hint;"

printf 3 > "$TABLE_PATH/metadata/version-hint.text"
rm -- "$TABLE_PATH/metadata/v4.metadata.json"

${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --iceberg_manifest_min_count_to_compact=1 -n --query "
    CREATE TABLE t_stale_hint ENGINE = IcebergLocal('$TABLE_PATH') SETTINGS iceberg_use_version_hint = 1;
    OPTIMIZE TABLE t_stale_hint MANIFEST;
    SELECT arraySort(groupArray(x)) FROM t_stale_hint;
    DROP TABLE t_stale_hint;"

${CLICKHOUSE_CLIENT} --query "
    SELECT arraySort(groupArray(x)) FROM icebergLocal('$TABLE_PATH', SETTINGS iceberg_recent_metadata_file_by_last_updated_ms_field = 1)"

rm -rf "$BASE"
