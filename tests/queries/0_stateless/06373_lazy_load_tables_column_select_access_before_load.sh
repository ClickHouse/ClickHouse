#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# `ALTER`, `UPDATE` and `DELETE` need `SELECT` on the columns their expressions read. For a table of a `lazy_load_tables`
# database that is not loaded yet, the check uses the columns of the stand-in: a user without `SELECT` on a column read
# is refused without loading the table, and a user with `SELECT` on the columns read is not refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"
USER="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS \`$DB\` SYNC;
    DROP USER IF EXISTS \`$USER\`;
    CREATE USER \`$USER\` IDENTIFIED WITH no_password;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.t (id UInt64, pub String, secret String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO \`$DB\`.t VALUES (1, 'a', 's');
    GRANT ALTER UPDATE, ALTER DELETE, ALTER ADD COLUMN, SELECT(id, pub) ON \`$DB\`.t TO \`$USER\`;"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

for query in \
    "ALTER TABLE \`$DB\`.t UPDATE pub = secret WHERE 1" \
    "UPDATE \`$DB\`.t SET pub = secret WHERE 1" \
    "DELETE FROM \`$DB\`.t WHERE secret = 's'" \
    "ALTER TABLE \`$DB\`.t ADD COLUMN c String ALIAS secret"
do
    $CLICKHOUSE_CLIENT --user "$USER" -q "$query" 2>&1 | grep -o -m1 'ACCESS_DENIED'
done
$CLICKHOUSE_CLIENT -q "SELECT 'denied', is_loaded FROM system.tables WHERE database = '$DB'"

$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.t UPDATE pub = 'b' WHERE id = 1 SETTINGS mutations_sync = 2"
$CLICKHOUSE_CLIENT --user "$USER" -q "ALTER TABLE \`$DB\`.t ADD COLUMN c String ALIAS pub"
$CLICKHOUSE_CLIENT -q "SELECT 'allowed', is_loaded FROM system.tables WHERE database = '$DB'"
$CLICKHOUSE_CLIENT -q "SELECT * FROM \`$DB\`.t"

$CLICKHOUSE_CLIENT -q "DROP DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "DROP USER \`$USER\`"
