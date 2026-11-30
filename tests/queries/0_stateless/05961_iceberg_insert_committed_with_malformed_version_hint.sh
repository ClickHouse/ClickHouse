#!/usr/bin/env bash
# Tags: no-fasttest
# An INSERT whose metadata file is committed succeeds when `version-hint.text` cannot be parsed: the hint is not a part of the commit.
# https://github.com/ClickHouse/ClickHouse/issues/135471

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
HINT="${TABLE}/metadata/version-hint.text"
CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

write_hint()
{
    $CH --query "INSERT INTO TABLE FUNCTION file('${HINT}', RawBLOB, 'value String') SELECT '$1' SETTINGS engine_file_truncate_on_insert = 1"
}

$CH --query "
    CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_use_version_hint = 1;
    INSERT INTO ${TABLE} VALUES (1);"

write_hint 'not-a-version'

# A writer without `iceberg_use_version_hint` finds the latest metadata file by listing, but still advances an existing hint.
$CH --send_logs_level=error --query "INSERT INTO TABLE FUNCTION icebergLocal('${TABLE_PATH}', 'Parquet', 'id Int64') VALUES (2)" \
    && echo "INSERT succeeded"
echo "hint: $($CH --query "SELECT * FROM file('${HINT}', RawBLOB)")"

write_hint '3'
$CH --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
