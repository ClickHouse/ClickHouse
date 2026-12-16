#!/usr/bin/env bash
# Tags: no-fasttest
# A commit does not fail after it is published because of `version-hint.text`: a hint that names no metadata file
# version is overwritten, and a hint that cannot be read is left in place.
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

check()
{
    echo "hint: $($CH --query "SELECT * FROM file('${HINT}', RawBLOB)")"
    $CH --query "SELECT arraySort(groupArray(id)) FROM icebergLocal('${TABLE_PATH}', SETTINGS iceberg_use_version_hint = 1)"
}

# The table finds the latest metadata file by listing, but advances an existing hint.
$CH --query "
    CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    INSERT INTO ${TABLE} VALUES (1);"

write_hint 'not-a-version'
$CH --send_logs_level=error --query "INSERT INTO ${TABLE} VALUES (2)" && echo "INSERT succeeded"
check

write_hint 'not-a-version'
$CH --send_logs_level=error --query "ALTER TABLE ${TABLE} DELETE WHERE id = 1" && echo "ALTER succeeded"
check

# A hint ahead of the commit is not moved backwards.
write_hint '9'
$CH --send_logs_level=error --query "INSERT INTO ${TABLE} VALUES (3)" && echo "INSERT succeeded"
echo "hint: $($CH --query "SELECT * FROM file('${HINT}', RawBLOB)")"

# A hint larger than the 10 MB the commit reads cannot be read, so it is left in place.
head -c 11000000 /dev/zero | tr '\0' '1' > "${TABLE_PATH}metadata/version-hint.text"
$CH --send_logs_level=error --query "INSERT INTO ${TABLE} VALUES (4)" && echo "INSERT succeeded"
$CH --send_logs_level=error --query "ALTER TABLE ${TABLE} DELETE WHERE id = 2" && echo "ALTER succeeded"
echo "hint length: $($CH --query "SELECT length(raw_blob) FROM file('${HINT}', RawBLOB)")"
write_hint '7'
check

# The readers read the hint up to its first line feed, so this hint is ahead of the commit too.
write_hint '99\nextra'
$CH --send_logs_level=error --query "INSERT INTO ${TABLE} VALUES (5)" && echo "INSERT succeeded"
echo "hint: $($CH --query "SELECT * FROM file('${HINT}', RawBLOB)")"

# The readers do not trim the hint, so this one names no version.
write_hint '99 '
$CH --send_logs_level=error --query "INSERT INTO ${TABLE} VALUES (6)" && echo "INSERT succeeded"
echo "hint: $($CH --query "SELECT * FROM file('${HINT}', RawBLOB)")"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
