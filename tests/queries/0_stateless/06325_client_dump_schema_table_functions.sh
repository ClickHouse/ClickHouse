#!/usr/bin/env bash
# Table functions can read a table before a materialized view or a `Remote` engine is created.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

db="${D}_f"
trap 'drop "$db"; rm -rf "$WORK"' EXIT

# Without the extra dependency the readers sort before their sources at the same dependency level.
run "
SET enable_eval_table_function = 1;
CREATE DATABASE $db;
CREATE TABLE $db.base (id UInt64) ENGINE = Memory;
CREATE VIEW $db.zzz_view AS SELECT id FROM $db.base;
CREATE TABLE $db.zzz_src (id UInt64, b UInt8 DEFAULT id IN $db.base, PROJECTION p (SELECT id, b ORDER BY b))
    ENGINE = MergeTree ORDER BY id;
CREATE TABLE $db.aaa_proxy ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', mergeTreeIndex('$db', 'zzz_src'));
CREATE MATERIALIZED VIEW $db.aaa_index ENGINE = Memory AS
    SELECT count() AS n FROM $db.base AS b CROSS JOIN mergeTreeIndex(concat('$db', ''), 'zzz_src') AS i;
CREATE MATERIALIZED VIEW $db.aaa_projection ENGINE = Memory AS
    SELECT count() AS n FROM $db.base AS b CROSS JOIN mergeTreeProjection('$db', concat('zzz', '_src'), 'p') AS p;
CREATE MATERIALIZED VIEW $db.aaa_eval ENGINE = Memory AS
    SELECT b.id AS id FROM $db.base AS b INNER JOIN eval(concat('SELECT id FROM ', concat('$db.', 'zzz_view'))) AS e ON b.id = e.id;
CREATE MATERIALIZED VIEW $db.aaa_remote ENGINE = Memory AS
    SELECT b.id AS id FROM $db.base AS b
    INNER JOIN remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', concat('$db.', 'zzz_view'), 'default') AS r ON b.id = r.id;
CREATE VIEW $db.after_remote AS SELECT id FROM $db.aaa_remote;
"

# An expression the client cannot inspect may read any table. Keep its own dependent after it.
run "
SET enable_eval_table_function = 1;
CREATE MATERIALIZED VIEW $db.aaa_unknown ENGINE = Memory AS
    SELECT b.id AS id FROM $db.base AS b INNER JOIN eval(reverse(reverse('SELECT id FROM $db.zzz_view'))) AS e ON b.id = e.id;
CREATE VIEW $db.after_unknown AS SELECT id FROM $db.aaa_unknown;
-- The computed argument names both the database and the table. The next argument is the user.
CREATE MATERIALIZED VIEW $db.aaa_remote_unknown ENGINE = Memory AS
    SELECT b.id AS id FROM $db.base AS b
    INNER JOIN remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', reverse(reverse('$db.zzz_view')), 'default') AS r ON b.id = r.id;
"

round_trip "$db" --enable_eval_table_function=1
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
