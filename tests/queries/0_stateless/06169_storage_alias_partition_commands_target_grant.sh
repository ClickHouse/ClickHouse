#!/usr/bin/env bash
# A partition command through an `Alias` table needs, on the target table, the `INSERT` grant that the same command
# needs on the target directly when it adds parts. The grants are checked before the commands are validated against the target.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_06169_${CLICKHOUSE_DATABASE}"
no_alter_user="user_06169_no_alter_${CLICKHOUSE_DATABASE}"

# Prints OK, or the error code of a query and, for ACCESS_DENIED, the missing grant.
function result()
{
    local user_name=$1
    shift
    local out
    if out=$($CLICKHOUSE_CLIENT --user "$user_name" --password password --send_logs_level=none "$@" 2>&1); then
        echo "OK"
        return
    fi
    local code
    code=$(echo "$out" | grep -oE '\(([A-Z_]+)\)' | tail -n1 | tr -d '()')
    if [ "$code" = "ACCESS_DENIED" ]; then
        echo "$code $(echo "$out" | grep -oE "necessary to have the grant [A-Z, ]+ ON [^ ]+" | head -n1 \
            | sed -e 's/^necessary to have the grant //' -e "s/${CLICKHOUSE_DATABASE}\./db./" -e 's/\.$//')"
    else
        echo "$code"
    fi
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user, $no_alter_user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $no_alter_user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE TABLE target (p UInt8, x UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY x;
    CREATE TABLE src (p UInt8, x UInt32) ENGINE = MergeTree PARTITION BY p ORDER BY x;
    INSERT INTO src VALUES (1, 10), (2, 20), (3, 30);
    INSERT INTO target VALUES (4, 40);
    ALTER TABLE target ATTACH PARTITION 3 FROM src;
    ALTER TABLE target DETACH PARTITION 3;
    CREATE TABLE alias_of_alias ENGINE = Alias(currentDatabase(), 'alias');
    CREATE TABLE alias ENGINE = Alias(currentDatabase(), 'target');
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.src TO $user, $no_alter_user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias_of_alias TO $user;
    GRANT ALTER ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT INSERT, ALTER ON ${CLICKHOUSE_DATABASE}.alias TO $no_alter_user;
"

echo "--- without INSERT on the target"
result "$user" -q "ALTER TABLE alias ATTACH PARTITION 1 FROM src"
result "$user" -q "ALTER TABLE alias REPLACE PARTITION 2 FROM src"
result "$user" -q "ALTER TABLE alias ATTACH PARTITION 3"
result "$user" -q "ALTER TABLE alias_of_alias ATTACH PARTITION 1 FROM src"

echo "--- checked before the commands are validated against the target"
result "$user" -q "ALTER TABLE alias ATTACH PARTITION (1, 2) FROM src"
result "$no_alter_user" -q "ALTER TABLE alias DROP PARTITION (1, 2)"
$CLICKHOUSE_CLIENT -q "SELECT p, x FROM target ORDER BY ALL"

echo "--- unchanged"
result "$user" -q "ALTER TABLE target ATTACH PARTITION 1 FROM src"
result "$user" -q "INSERT INTO alias VALUES (1, 1)"
result "$no_alter_user" -q "ALTER TABLE alias ATTACH PARTITION 1 FROM src"
result "$user" -q "ALTER TABLE alias DROP PARTITION 4"

echo "--- with INSERT on the target"
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.target TO $user"
result "$user" -q "ALTER TABLE alias ATTACH PARTITION 1 FROM src"
result "$user" -q "ALTER TABLE alias REPLACE PARTITION 2 FROM src"
result "$user" -q "ALTER TABLE alias ATTACH PARTITION 3"
result "$user" -q "ALTER TABLE alias_of_alias ATTACH PARTITION 1 FROM src"
$CLICKHOUSE_CLIENT -q "SELECT p, x FROM target ORDER BY ALL"

$CLICKHOUSE_CLIENT -q "DROP USER $user, $no_alter_user"
