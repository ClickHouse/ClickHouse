#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: in a `Replicated` database the `CREATE` runs from the DDL queue without the user,
# so the check asserted here does not apply there. See https://github.com/ClickHouse/ClickHouse/issues/111561
# The arguments of the `FileLog` engine are expressions of the user who creates the table. They are evaluated with
# the access rights of that user: a scalar subquery in an argument requires the grant on the tables it reads.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06184_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"
db="${CLICKHOUSE_DATABASE}"
dir="${CLICKHOUSE_TEST_UNIQUE_NAME}"
# On this branch `FileLog` does not resolve a relative path against `user_files_path`, so the path is absolute.
file_log_path="${USER_FILES_PATH}/${dir}"

mkdir -p "${USER_FILES_PATH}/${dir:?}"
echo "line" > "${USER_FILES_PATH}/${dir:?}/a.txt"

# Prints the error code of a query, or OK.
function result()
{
    local out
    if out=$($user_client --send_logs_level=none "$@" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';

    CREATE TABLE secret (path String, format String) ENGINE = MergeTree ORDER BY path;
    INSERT INTO secret VALUES ('$file_log_path', 'LineAsString');

    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.file_log_path TO $user;
    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.file_log_format TO $user;
    GRANT TABLE ENGINE ON FileLog TO $user;
"

create_path="CREATE TABLE $db.file_log_path (line String) ENGINE = FileLog((SELECT any(path) FROM $db.secret), 'LineAsString')"
create_format="CREATE TABLE $db.file_log_format (line String) ENGINE = FileLog('$file_log_path', (SELECT any(format) FROM $db.secret))"

echo "--- the user has no grant on the table used in the arguments"
result -q "$create_path"
result -q "$create_format"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'file_log%'"

echo "--- the user has the grant"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON $db.secret TO $user"
result -q "$create_path"
result -q "$create_format"
$CLICKHOUSE_CLIENT -q "
    SELECT name, replaceOne(engine_full, '$file_log_path', 'dir') FROM system.tables
    WHERE database = currentDatabase() AND name LIKE 'file_log%' ORDER BY name"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE file_log_path;
    DROP TABLE file_log_format;
    DROP USER $user;
"
rm -rf "${USER_FILES_PATH:?}/${dir:?}"
