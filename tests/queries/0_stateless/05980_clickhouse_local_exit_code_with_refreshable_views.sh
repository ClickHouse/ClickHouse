#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"

# The reproduction from the issue: every start refreshes both views, and a failed query exits while they run.
${CLICKHOUSE_LOCAL} --path "$DATA_DIR/issue" -q "
    CREATE DATABASE demo ENGINE = Atomic;
    CREATE TABLE demo.s (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO demo.s VALUES (1), (2);
    CREATE TABLE demo.t1 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE demo.t2 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW demo.replace_mv REFRESH EVERY 1 HOUR TO demo.t1 AS SELECT id FROM demo.s;
    CREATE MATERIALIZED VIEW demo.append_mv REFRESH EVERY 1 HOUR APPEND TO demo.t2 AS SELECT id FROM demo.s;
    SYSTEM WAIT VIEW demo.replace_mv;
    SYSTEM WAIT VIEW demo.append_mv;"
for _ in {1..5}; do
    ${CLICKHOUSE_LOCAL} --path "$DATA_DIR/issue" -q "SELECT * FROM no_such_table" > /dev/null 2>&1
    echo $?
done | sort -u

# The same race, deterministic: db_a (the target's database) shuts down before db_b (the view's), one table at a
# time and 1 s per table, while the view refreshes every second into it.
${CLICKHOUSE_LOCAL} --path "$DATA_DIR/split" -q "
    CREATE DATABASE db_a ENGINE = Atomic;
    CREATE DATABASE db_b ENGINE = Atomic;
    CREATE TABLE db_a.f1 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE db_a.f2 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE db_a.t1 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE db_b.s (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO db_b.s VALUES (1), (2);
    CREATE MATERIALIZED VIEW db_b.mv REFRESH EVERY 1 SECOND TO db_a.t1 AS SELECT id FROM db_b.s;
    SYSTEM WAIT VIEW db_b.mv;"
${CLICKHOUSE_LOCAL} --path "$DATA_DIR/split" -q "
    SYSTEM ENABLE FAILPOINT database_catalog_shutdown_sleep_per_table;
    SELECT * FROM no_such_table" -- --database_catalog_shutdown_table_concurrency=1 > /dev/null 2>&1
echo $?

rm -rf "$DATA_DIR"
