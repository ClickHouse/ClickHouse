#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# A user without any rights on an `Alias` is told about the alias when they query it, and not about its target,
# also when the target is a deferred table of a `lazy_load_tables` database that is not loaded yet.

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
    CREATE TABLE \`$DB\`.super_secret_t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE alias ENGINE = Alias(\`$DB\`, super_secret_t) SETTINGS allow_experimental_alias_table_engine = 1;
"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE \`$DB\`"

for query in \
    "SELECT * FROM alias" \
    "EXPLAIN QUERY TREE SELECT * FROM alias" \
    "INSERT INTO alias VALUES (1)"
do
    output=$($CLICKHOUSE_CLIENT --user "$USER" -q "$query" < /dev/null 2>&1)
    echo "$output" | grep -o -m1 'ACCESS_DENIED'
    echo "$output" | grep -c 'super_secret_t'
done

$CLICKHOUSE_CLIENT -q "SELECT is_loaded FROM system.tables WHERE database = '$DB' AND name = 'super_secret_t'"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE alias;
    DROP DATABASE \`$DB\` SYNC;
    DROP USER \`$USER\`;
"
