#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

EXTERNAL_DIR="$CUR_DIR/${CLICKHOUSE_TEST_UNIQUE_NAME}_ssd_cache_target"
LINK_PATH="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}_ssd_cache_link"

mkdir -p "$EXTERNAL_DIR"
ln -s "$EXTERNAL_DIR" "$LINK_PATH"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP DICTIONARY IF EXISTS legacy_ssd_cache_user_files_symlink" > /dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS legacy_ssd_cache_user_files_symlink_source" > /dev/null
    rm -f "$LINK_PATH"
    rm -rf "$EXTERNAL_DIR"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "CREATE TABLE legacy_ssd_cache_user_files_symlink_source (id UInt64, value String) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} --query "INSERT INTO legacy_ssd_cache_user_files_symlink_source VALUES (1, 'one')"

${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY legacy_ssd_cache_user_files_symlink
    (
        id UInt64,
        value String DEFAULT ''
    )
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'legacy_ssd_cache_user_files_symlink_source' DB '${CLICKHOUSE_DATABASE}'))
    LIFETIME(0)
    LAYOUT(SSD_CACHE(SIZE_IN_CELLS 1024 PATH '${LINK_PATH}/cache'))"

# `CREATE DICTIONARY` loads the dictionary lazily, and the `SSD_CACHE` storage checks and opens its path only
# on the first load, so force it.
${CLICKHOUSE_CLIENT} --query "SELECT dictGet('legacy_ssd_cache_user_files_symlink', 'value', toUInt64(1))"
