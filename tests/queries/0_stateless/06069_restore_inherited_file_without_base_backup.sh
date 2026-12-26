#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

s3_url="http://localhost:11111/test/backups/$CLICKHOUSE_DATABASE/missing_base"
s3_location="S3('$s3_url', 'test', 'testtest')"
metadata="s3('$s3_url/.backup', 'test', 'testtest', 'LineAsString')"

db=$CLICKHOUSE_DATABASE
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE $db.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_full_part_storage_on_object_storage = 0;
    INSERT INTO $db.t SELECT number FROM numbers(10);
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $s3_location FORMAT Null"

# Mark a data file of the part as inherited from a base backup, which the backup doesn't have.
bin_entry="<name>data/$db/t/[^<]+[.]bin</name><size>[0-9]+</size><checksum>[0-9a-f]+</checksum>"
entry=$($CLICKHOUSE_CLIENT --param_re="$bin_entry" -q "SELECT extract(line, {re:String}) FROM $metadata WHERE match(line, {re:String})")
content=$($CLICKHOUSE_CLIENT --param_entry="$entry" -q "
    SELECT replaceOne(line, {entry:String}, concat({entry:String}, '<use_base>true</use_base>'))
    FROM $metadata FORMAT LineAsString")
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION $metadata SETTINGS s3_truncate_on_insert = 1 FORMAT LineAsString" <<< "$content"

$CLICKHOUSE_CLIENT --param_re="${bin_entry}<use_base>true</use_base>" -q "SELECT countIf(match(line, {re:String})) FROM $metadata"

$CLICKHOUSE_CLIENT -q "RESTORE TABLE $db.t AS $db.t2 FROM $s3_location FORMAT Null" 2>&1 | grep -cF 'NO_BASE_BACKUP'
$CLICKHOUSE_CLIENT -q "SELECT 1"
