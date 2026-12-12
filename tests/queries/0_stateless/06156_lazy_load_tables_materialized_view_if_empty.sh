#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

# `TRUNCATE ... IF EMPTY` and `DROP ... IF EMPTY` of a materialized view must see the rows of its inner table
# after a database with `lazy_load_tables` is reattached, when the inner table is not loaded yet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_lazy"

$CLICKHOUSE_CLIENT -q "
    DROP DATABASE IF EXISTS \`$DB\` SYNC;
    CREATE DATABASE \`$DB\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`$DB\`.src (x UInt64) ENGINE = Null;
    CREATE MATERIALIZED VIEW \`$DB\`.mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM \`$DB\`.src;
    INSERT INTO \`$DB\`.src VALUES (7);
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE IF EMPTY \`$DB\`.mv" 2>&1 | grep -o -m1 'TABLE_NOT_EMPTY'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM \`$DB\`.mv"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC; ATTACH DATABASE \`$DB\`;"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EMPTY \`$DB\`.mv" 2>&1 | grep -o -m1 'TABLE_NOT_EMPTY'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM \`$DB\`.mv"

# The same through an `Alias` of the view: the alias reports the row count of the view, which takes it from the inner table.
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_alias_table_engine = 1;
    CREATE MATERIALIZED VIEW \`$DB\`.mv2 ENGINE = MergeTree ORDER BY x AS SELECT x FROM \`$DB\`.src;
    INSERT INTO \`$DB\`.src VALUES (8);
    CREATE TABLE \`$DB\`.a ENGINE = Alias(\`$DB\`, mv2);
    DETACH DATABASE \`$DB\` SYNC;
    ATTACH DATABASE \`$DB\`;
"

$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE IF EMPTY \`$DB\`.a" 2>&1 | grep -o -m1 'TABLE_NOT_EMPTY'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM \`$DB\`.mv2"

$CLICKHOUSE_CLIENT -q "DETACH DATABASE \`$DB\` SYNC; ATTACH DATABASE \`$DB\`;"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EMPTY \`$DB\`.a" 2>&1 | grep -o -m1 'TABLE_NOT_EMPTY'
$CLICKHOUSE_CLIENT -q "EXISTS TABLE \`$DB\`.a"

$CLICKHOUSE_CLIENT -q "DROP DATABASE \`$DB\` SYNC"
