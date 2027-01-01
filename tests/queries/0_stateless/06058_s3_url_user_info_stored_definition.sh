#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new S3 URL with user information is rejected (see 06057). A definition stored before that check still loads:
# the user information is ignored, with a warning. It is emulated in a clickhouse-local data directory:
# the stored definitions of valid tables are rewritten, and the next start loads them.
data="${CLICKHOUSE_TMP:?}/06058_data"
rm -rf "$data" "$data.sql" "$data.log"

# Adds user information (the second argument, `usr:pw@` by default) to the S3 URLs of a stored definition.
function add_user_info()
{
    local user_info="${2:-usr:pw@}"
    $CLICKHOUSE_LOCAL --param_metadata="$1" --param_copy="$data.sql" --param_user_info="$user_info" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
            SELECT replaceAll(replaceAll(raw_blob, 'http://localhost:11111/', 'http://' || {user_info:String} || 'localhost:11111/'),
                's3://', 's3://' || {user_info:String})
            FROM file({metadata:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
}

disk="disk(name = 'disk_06058', type = s3, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/',
    access_key_id = 'clickhouse', secret_access_key = 'clickhouse')"
# The table on this disk is detached permanently, so the start does not load it, and the short ATTACH makes its disk.
disk_parked="disk(name = 'disk_06058_parked', type = s3, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_parked/',
    access_key_id = 'clickhouse', secret_access_key = 'clickhouse')"
$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE DATABASE d;
    CREATE TABLE d.t (x UInt8) ENGINE = S3('http://localhost:11111/test/06058.csv', 'CSV');
    CREATE TABLE d.t_disk (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${disk};
    INSERT INTO d.t_disk VALUES (1);
    CREATE TABLE d.t_parked (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${disk_parked};
    INSERT INTO d.t_parked VALUES (2);
    DETACH TABLE d.t_parked PERMANENTLY;
    CREATE TABLE d.t_url (x UInt8) AS url('s3://bucket-06058/key.csv', 'CSV', 'x UInt8');
    INSERT INTO FUNCTION s3('http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_db.csv', 'clickhouse', 'clickhouse', 'CSV', 'x UInt8')
        SETTINGS s3_truncate_on_insert = 1 VALUES (3);
    CREATE DATABASE d_s3 ENGINE = S3('http://localhost:11111/test/', 'NOSIGN')"
add_user_info "$data/metadata/d/t.sql"
add_user_info "$data/metadata/d/t_disk.sql"
add_user_info "$data/metadata/d/t_parked.sql"
add_user_info "$data/metadata/d/t_url.sql"
# An empty user information (`http://@host/`) in the URL prefix of an `S3` database.
add_user_info "$data/metadata/d_s3.sql" '@'

# The tables load at the start, and `t` and `t_url` load again after a short ATTACH. Each load writes a warning.
# The short ATTACH of `t_parked` makes its disk, which also ignores the user information with a warning.
$CLICKHOUSE_LOCAL --path="$data" --logger.console=1 --logger.level=warning -q "
    SELECT name FROM system.tables WHERE database = 'd' ORDER BY name;
    SELECT * FROM d.t_disk;
    DETACH TABLE d.t;
    ATTACH TABLE d.t;
    DETACH TABLE d.t_url;
    ATTACH TABLE d.t_url;
    ATTACH TABLE d.t_parked;
    SELECT * FROM d.t_parked;
    SELECT name FROM system.tables WHERE database = 'd' ORDER BY name;
    EXISTS TABLE d_s3.\`${CLICKHOUSE_TEST_UNIQUE_NAME}_db.csv\`;
    SELECT * FROM d_s3.\`${CLICKHOUSE_TEST_UNIQUE_NAME}_db.csv\`;
    DETACH DATABASE d_s3;
    ATTACH DATABASE d_s3;
    SELECT * FROM d_s3.\`${CLICKHOUSE_TEST_UNIQUE_NAME}_db.csv\`;
    SHOW CREATE DATABASE d_s3 FORMAT TSVRaw" 2>"$data.log"
grep -cE 'The S3 URL of table d\.t( \([0-9a-f-]+\))? has user information' "$data.log"
grep -c 'The endpoint of disk `disk_06058` has user information' "$data.log"
grep -c 'The endpoint of disk `disk_06058_parked` has user information' "$data.log"
# `url` gives the `s3://` URL of `t_url` to the `s3` table function, which logs it without the table name.
grep -q 'The S3 URL of a stored table definition has user information' "$data.log" && echo 'url warning'
# The database removes the user information from its URL prefix when it loads: at the start and on the short ATTACH.
grep -c 'The URL of database d_s3 has user information' "$data.log"

# New SQL with the same URLs is rejected: full definitions (also `AS url(...)`), and the same disk definition, which finds the loaded disk.
$CLICKHOUSE_LOCAL --path="$data" -q "
    ATTACH TABLE d.t2 UUID '00000000-0000-0000-0000-000000006058' (x UInt8)
        ENGINE = S3('http://usr:pw@localhost:11111/test/06058.csv', 'CSV'); -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected table';
    CREATE TABLE d.t_url2 (x UInt8) AS url('s3://usr:pw@bucket-06058/key.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    ATTACH TABLE d.t_url3 UUID '00000000-0000-0000-0000-000000006060' (x UInt8)
        AS url('s3://usr:pw@bucket-06058/key.csv', 'CSV', 'x UInt8'); -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected url table';
    CREATE DATABASE d_s3_new ENGINE = S3('http://@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }
    ATTACH DATABASE d_s3_full ENGINE = S3('http://usr:pw@localhost:11111/test/', 'NOSIGN'); -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected database'"
$CLICKHOUSE_LOCAL --path="$data" -q "
    CREATE TABLE d.t_disk2 (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${disk//http:\/\/localhost/http://usr:pw@localhost}" 2>&1 \
    | grep -q 'User information is not supported in an S3 URL' && echo 'rejected disk'
# A full ATTACH is new SQL too. Its disk is not loaded yet, so the disk factory makes it and rejects the endpoint.
disk_full="disk(name = 'disk_06058_full', type = s3, endpoint = 'http://usr:pw@localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_full/',
    access_key_id = 'clickhouse', secret_access_key = 'clickhouse')"
$CLICKHOUSE_LOCAL --path="$data" -q "
    ATTACH TABLE d.t_full UUID '00000000-0000-0000-0000-000000006059' (x UInt8) ENGINE = MergeTree ORDER BY x
        SETTINGS disk = ${disk_full}" 2>&1 \
    | grep -q 'User information is not supported in an S3 URL' && echo 'rejected disk in a full ATTACH'

# A backup of `t` has its stored definition with the user information, as a backup made by an older version. RESTORE makes
# a new table from a backup, which may come from anywhere, so it is new SQL: the definition is rejected and no table is made.
$CLICKHOUSE_LOCAL --path="$data" -q "
    BACKUP TABLE d.t TO Memory('06058') FORMAT Null;
    RESTORE TABLE d.t AS d.t_restored FROM Memory('06058') FORMAT Null; -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected restore', count() FROM system.tables WHERE database = 'd' AND name = 't_restored'"

$CLICKHOUSE_LOCAL --path="$data" -q "DROP TABLE d.t_disk SYNC; DROP TABLE d.t_parked SYNC"
rm -rf "$data" "$data.sql" "$data.log"

# The same for the move destination of an S3Queue table: a short ATTACH ignores the user information in it, with a warning,
# and the move works. New SQL with it is rejected. The queue needs Keeper, so it runs in one process with an in-process Keeper.
queue_data="${CLICKHOUSE_TMP:?}/06058_queue"
rm -rf "$queue_data" "$queue_data.sql" "$queue_data.xml" "$queue_data.log"
cat > "$queue_data.xml" <<EOF
<clickhouse>
    <zookeeper>
        <implementation>testkeeper</implementation>
    </zookeeper>
</clickhouse>
EOF
queue_path="test/${CLICKHOUSE_TEST_UNIQUE_NAME}_queue"
queue="S3Queue('http://localhost:11111/${queue_path}/*', 'clickhouse', 'clickhouse', 'CSV')"
move_uri="http://localhost:11111/test/"
move_uri_with_user_info="http://usr:pw@localhost:11111/test/"
move="after_processing = 'move', after_processing_move_prefix = '${CLICKHOUSE_TEST_UNIQUE_NAME}_moved',
    after_processing_move_access_key_id = 'clickhouse', after_processing_move_secret_access_key = 'clickhouse'"
# The direct SELECT with `commit_on_select` processes the file, and then moves it.
$CLICKHOUSE_LOCAL --config-file="$queue_data.xml" --path="$queue_data" --logger.console=1 --logger.level=warning \
    --param_metadata="$queue_data/metadata/d/q.sql" --param_copy="$queue_data.sql" -q "
    INSERT INTO FUNCTION s3('http://localhost:11111/${queue_path}/a.csv', 'clickhouse', 'clickhouse', 'CSV', 'x String')
        SETTINGS s3_truncate_on_insert = 1 VALUES ('a');
    CREATE DATABASE d;
    CREATE TABLE d.q (x String) ENGINE = ${queue}
        SETTINGS mode = 'unordered', commit_on_select = 1, ${move}, after_processing_move_uri = '${move_uri}';
    DETACH TABLE d.q;
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceAll(raw_blob, '\'${move_uri}\'', '\'${move_uri_with_user_info}\'') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB');
    ATTACH TABLE d.q;
    SELECT x FROM d.q SETTINGS stream_like_engine_allow_direct_select = 1;
    SELECT count() FROM s3('http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_moved/*', 'clickhouse', 'clickhouse', 'One');
    SELECT count() FROM s3('http://localhost:11111/${queue_path}/*', 'clickhouse', 'clickhouse', 'One');
    ALTER TABLE d.q MODIFY SETTING after_processing_move_uri = '${move_uri_with_user_info}new/'; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE d.q2 (x String) ENGINE = ${queue}
        SETTINGS mode = 'unordered', after_processing_move_uri = '${move_uri_with_user_info}'; -- { serverError BAD_ARGUMENTS }
    ATTACH TABLE d.q3 UUID '00000000-0000-0000-0000-000000006058' (x String) ENGINE = ${queue}
        SETTINGS mode = 'unordered', after_processing_move_uri = '${move_uri_with_user_info}'; -- { serverError BAD_ARGUMENTS }
    SELECT 'rejected move destination';
    DROP TABLE d.q SYNC" 2>"$queue_data.log"
grep -cE 'The S3 move destination of table d\.q( \([0-9a-f-]+\))? has user information' "$queue_data.log"
rm -rf "$queue_data" "$queue_data.sql" "$queue_data.xml" "$queue_data.log"
