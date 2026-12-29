#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user03788_$CLICKHOUSE_DATABASE"
db=${CLICKHOUSE_DATABASE}

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS join_table;
CREATE TABLE join_table (id UInt8, secret String, payload String) ENGINE=Join(ANY, LEFT, id);
INSERT INTO join_table VALUES (1, 'SENSITIVE_DATA', 'payload1');

DROP USER IF EXISTS $user;
CREATE USER $user IDENTIFIED WITH no_password;
"

$CLICKHOUSE_CLIENT --user $user -m -q "SELECT * FROM join_table; -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table', 'secret', 1); -- { serverError ACCESS_DENIED }"

$CLICKHOUSE_CLIENT -m -q "GRANT SELECT ON $db.join_table TO $user"

$CLICKHOUSE_CLIENT --user $user -m -q "SELECT * FROM join_table"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table', 'secret', 1)"

$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT(secret) ON $db.join_table FROM $user;"

$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table', 'secret', 1); -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT secret FROM join_table; -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table', 'payload', 1)"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT payload FROM join_table;"

$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT(id) ON $db.join_table FROM $user;"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT id FROM join_table; -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table', 'payload', 1); -- { serverError ACCESS_DENIED }"


# `joinGet` through an `Alias` needs the same access as a read through it: on the alias and on the `Join` table.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS join_table_alias_outer;
DROP TABLE IF EXISTS join_table_alias;
CREATE TABLE join_table_alias_outer ENGINE = Alias('join_table_alias');
CREATE TABLE join_table_alias ENGINE = Alias('join_table');
REVOKE ALL ON *.* FROM $user;
GRANT SELECT ON $db.join_table_alias TO $user;
"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'secret', 1); -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet(join_table_alias, 'secret', 1); -- { serverError ACCESS_DENIED }"

$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT ON $db.join_table_alias FROM $user; GRANT SELECT ON $db.join_table TO $user;"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'secret', 1); -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet(join_table_alias, 'secret', 1); -- { serverError ACCESS_DENIED }"

$CLICKHOUSE_CLIENT -m -q "GRANT SELECT ON $db.join_table_alias TO $user"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'secret', 1), joinGetOrNull(join_table_alias, 'secret', 1)"

for table in join_table_alias join_table; do
    $CLICKHOUSE_CLIENT -m -q "REVOKE SELECT(secret) ON $db.$table FROM $user;"
    $CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'secret', 1); -- { serverError ACCESS_DENIED }"
    $CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'payload', 1)"
    $CLICKHOUSE_CLIENT -m -q "GRANT SELECT ON $db.$table TO $user"
done

$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT(id) ON $db.join_table_alias FROM $user;"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias', 'payload', 1); -- { serverError ACCESS_DENIED }"

# In a chain, the alias in the middle needs it as well. `SHOW TABLES` lets the lookup pass, so that the `SELECT` check decides.
$CLICKHOUSE_CLIENT -m -q "GRANT SELECT ON $db.join_table_alias TO $user; GRANT SELECT ON $db.join_table_alias_outer TO $user;"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias_outer', 'secret', 1)"
$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT ON $db.join_table_alias FROM $user; GRANT SHOW TABLES ON $db.join_table_alias TO $user;"
$CLICKHOUSE_CLIENT --user $user -m -q "SELECT joinGet('$db.join_table_alias_outer', 'secret', 1); -- { serverError ACCESS_DENIED }"

# The error names the alias, not a table that the user cannot see.
$CLICKHOUSE_CLIENT -m -q "REVOKE SELECT ON $db.join_table FROM $user;"
for table in "'$db.join_table_alias'" join_table_alias_outer; do
    $CLICKHOUSE_CLIENT --user $user -q "SELECT joinGet($table, 'secret', 1)" 2>&1 | grep -o "the table that $db\.join_table_alias\b" | uniq | sed "s/$db/db/"
done

$CLICKHOUSE_CLIENT -m -q "DROP TABLE join_table_alias_outer"
$CLICKHOUSE_CLIENT -m -q "DROP TABLE join_table_alias"

$CLICKHOUSE_CLIENT -m -q "DROP USER $user"
