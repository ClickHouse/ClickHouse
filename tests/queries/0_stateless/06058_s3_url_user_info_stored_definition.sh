#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the S3 library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new S3 URL with user information is rejected (see 06057). A definition stored before that check still loads:
# the user information is ignored, with a warning. It is emulated in a clickhouse-local data directory:
# the stored definition of a valid table is rewritten, and the next start loads it.
data="${CLICKHOUSE_TMP:?}/06058_data"
rm -rf "$data" "$data.sql" "$data.log"

$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE DATABASE d;
    CREATE TABLE d.t (x UInt8) ENGINE = S3('http://localhost:11111/test/06058.csv', 'CSV')"
$CLICKHOUSE_LOCAL --param_metadata="$data/metadata/d/t.sql" --param_copy="$data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, 'http://localhost:11111/', 'http://usr:pw@localhost:11111/') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"

# The table loads at the start and again after a short ATTACH. Each load writes the warning.
$CLICKHOUSE_LOCAL --path="$data" --logger.console=1 --logger.level=warning -q "
    SELECT name FROM system.tables WHERE database = 'd';
    DETACH TABLE d.t;
    ATTACH TABLE d.t;
    SELECT name FROM system.tables WHERE database = 'd'" 2>"$data.log"
grep -c 'User information is not supported in an S3 URL, so it is ignored' "$data.log"

# A full definition with the same URL is new input, so it is rejected.
$CLICKHOUSE_LOCAL --path="$data" -q "
    ATTACH TABLE d.t2 UUID '00000000-0000-0000-0000-000000006058' (x UInt8)
        ENGINE = S3('http://usr:pw@localhost:11111/test/06058.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected'"

rm -rf "$data" "$data.sql" "$data.log"
