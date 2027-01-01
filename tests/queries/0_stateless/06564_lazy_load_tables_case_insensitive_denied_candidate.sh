#!/usr/bin/env bash
# Tags: no-replicated-database, no-darwin
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-darwin: the tables `Twin` and `TWIN` need metadata files whose names differ only by case, which collide on the case-insensitive file system of macOS.

# A case-insensitive table lookup must choose the only table the user may see. A deferred table of a
# `lazy_load_tables` database whose name differs only by case and which the user may not load is skipped
# instead of failing the query with `ACCESS_DENIED`, and it is not loaded.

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
    CREATE TABLE \`$DB\`.Twin (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE \`$DB\`.TWIN (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO \`$DB\`.Twin VALUES (42);
    GRANT SELECT ON \`$DB\`.Twin TO \`$USER\`;"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

echo "visible candidate:"
$CLICKHOUSE_CLIENT --user "$USER" --enable_case_insensitive_syntax 1 -q "SELECT count(), max(id) FROM \`$DB\`.twin"
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' ORDER BY name"

echo "no visible candidate:"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON \`$DB\`.Twin FROM \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" --enable_case_insensitive_syntax 1 -q "SELECT count() FROM \`$DB\`.twin" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|UNKNOWN_TABLE'
$CLICKHOUSE_CLIENT -q "SELECT name, is_loaded FROM system.tables WHERE database = '$DB' ORDER BY name"

echo "both visible:"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON \`$DB\`.* TO \`$USER\`"
$CLICKHOUSE_CLIENT --user "$USER" --enable_case_insensitive_syntax 1 -q "SELECT count() FROM \`$DB\`.twin" 2>&1 | grep -o -m1 -E 'AMBIGUOUS_IDENTIFIER'

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`;"
