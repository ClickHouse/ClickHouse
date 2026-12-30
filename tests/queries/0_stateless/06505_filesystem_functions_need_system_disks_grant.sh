#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# The server logs would repeat the error messages.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="${CLICKHOUSE_DATABASE}_test_user_06505"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
"

# Runs the queries as the user. Prints the results and the whole error messages, but without the address, the name of the
# user and the text of the query. Equal adjacent lines are printed once, with their number.
function run_as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "password" --ignore-error -q "$1" 2>&1 \
        | grep -v -e '^Received exception from server' -e '^(query: ' \
        | sed -E -e 's/ DB::Exception: Received from [^ ]+ DB::Exception://' -e "s/$user/<user>/g" -e 's/: In scope .*\. \(/. (/' \
        | uniq -c | sed -E 's/^ +//'
}

function grant()
{
    $CLICKHOUSE_CLIENT -q "REVOKE ALL ON *.* FROM $user"
    [ -z "$1" ] || $CLICKHOUSE_CLIENT -q "GRANT $1 TO $user"
}

echo "--- no grants: an existing disk, an unknown disk and the default disk give the same error"
run_as_user "
SELECT filesystemCapacity('default');
SELECT filesystemCapacity('nonexistent_disk');
SELECT filesystemCapacity();
SELECT filesystemAvailable('default');
SELECT filesystemAvailable('nonexistent_disk');
SELECT filesystemAvailable();
SELECT filesystemUnreserved('default');
SELECT filesystemUnreserved('nonexistent_disk');
SELECT filesystemUnreserved();
"

# The error names the columns only to a user with `SHOW COLUMNS`.
for access in "SHOW COLUMNS, SELECT(name)" "SELECT(name, total_space)" "SELECT(name, free_space)" "SELECT(name, unreserved_space)"; do
    echo "--- $access"
    grant "$access ON system.disks"
    run_as_user "
    SELECT 'capacity', filesystemCapacity('default') > 0;
    SELECT 'available', filesystemAvailable('default') > 0;
    SELECT 'unreserved', filesystemUnreserved('default') > 0;
    "
done

echo "--- SELECT on the table"
grant "SELECT ON system.disks"
run_as_user "
SELECT filesystemCapacity('default') = (SELECT total_space FROM system.disks WHERE name = 'default');
SELECT filesystemCapacity() > 0, filesystemAvailable() > 0, filesystemUnreserved() > 0;
SELECT filesystemCapacity('nonexistent_disk'); -- { serverError UNKNOWN_DISK }
SELECT filesystemAvailable('nonexistent_disk'); -- { serverError UNKNOWN_DISK }
SELECT filesystemUnreserved('nonexistent_disk'); -- { serverError UNKNOWN_DISK }
"

echo "--- no grant on system.disks: a stored expression and a view with the rights of its definer"
$CLICKHOUSE_CLIENT -q "
CREATE VIEW definer_view DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT filesystemCapacity() > 0;
CREATE VIEW invoker_view SQL SECURITY INVOKER AS SELECT filesystemCapacity() > 0;
"
grant "SELECT, CREATE TABLE ON $CLICKHOUSE_DATABASE.*, TABLE ENGINE ON Memory"
run_as_user "
CREATE TABLE with_default (a UInt8, b UInt64 DEFAULT filesystemCapacity()) ENGINE = Memory;
SELECT 'definer', * FROM definer_view;
SELECT 'invoker', * FROM invoker_view;
"
$CLICKHOUSE_CLIENT -q "
DROP VIEW definer_view;
DROP VIEW invoker_view;
"

on_volume_queries="
SYSTEM STOP MERGES ON VOLUME default.default;
SYSTEM STOP MERGES ON VOLUME default.nonexistent_volume;
SYSTEM STOP MERGES ON VOLUME nonexistent_policy.nonexistent_volume;
SYSTEM START MERGES ON VOLUME default.default;
SYSTEM START MERGES ON VOLUME default.nonexistent_volume;
SYSTEM START MERGES ON VOLUME nonexistent_policy.nonexistent_volume;
"

echo "--- ON VOLUME, no grants"
grant ""
run_as_user "$on_volume_queries"

echo "--- ON VOLUME, SYSTEM MERGES on a database"
grant "SYSTEM MERGES ON $CLICKHOUSE_DATABASE.*"
run_as_user "$on_volume_queries"

# `STOP` with an existing volume would stop the merges of the tests that run at the same time.
echo "--- ON VOLUME, SYSTEM MERGES"
grant "SYSTEM MERGES ON *.*"
run_as_user "
SYSTEM START MERGES ON VOLUME default.default;
SYSTEM START MERGES ON VOLUME default.nonexistent_volume; -- { serverError UNKNOWN_VOLUME }
SYSTEM START MERGES ON VOLUME nonexistent_policy.nonexistent_volume; -- { serverError UNKNOWN_POLICY }
SYSTEM STOP MERGES ON VOLUME default.nonexistent_volume; -- { serverError UNKNOWN_VOLUME }
SYSTEM STOP MERGES ON VOLUME nonexistent_policy.nonexistent_volume; -- { serverError UNKNOWN_POLICY }
SELECT 'done';
"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
