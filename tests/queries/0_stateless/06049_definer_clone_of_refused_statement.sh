#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ephemeral definer is stored as a clone `<user>:definer`. A statement that fails or creates nothing leaves none.

db=${CLICKHOUSE_DATABASE}
memory_db="${CLICKHOUSE_DATABASE}_memory"
p="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
users="engine missing_source mv rmv rmv_grants mv_inner attach attach_validate attach_detached exists if_not_exists invoker_exists invoker_failed invoker_replace alter_engine alter_missing alter_invoker_missing twice rmv_untracked memory_attach memory_validate partial partial_invoker"
user_list=$(for u in $users; do printf '%s, ' "${p}_$u"; done)
clone_list=$(for u in $users; do printf '`%s:definer`, ' "${p}_$u"; done)

${CLICKHOUSE_CLIENT} <<EOF
CREATE USER ${user_list%, } IN memory;
CREATE TABLE $db.t (x Int32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_log (x String) ENGINE = Log;
CREATE TABLE $db.replaced (x Int32) ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.replaced VALUES (1);
CREATE TABLE $db.detached (x Int32) ENGINE = Memory;
DETACH TABLE $db.detached;
CREATE VIEW $db.v AS SELECT 1 AS x;
CREATE DATABASE $memory_db ENGINE = Memory;
CREATE VIEW $memory_db.v3 AS SELECT 1 AS x;
CREATE VIEW $memory_db.v4 AS SELECT 1 AS x;
EOF

read -r uuid_rmv uuid_mv uuid_view <<< "$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4(1), generateUUIDv4(2), generateUUIDv4(3)")"

echo "-- failed statements"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t2 (x Int32) ENGINE = MergeTree ORDER BY x DEFINER = ${p}_engine SQL SECURITY DEFINER; -- { serverError BAD_ARGUMENTS }
CREATE VIEW $db.v4 DEFINER = ${p}_missing_source SQL SECURITY DEFINER AS SELECT * FROM $db.missing; -- { serverError UNKNOWN_TABLE }
CREATE MATERIALIZED VIEW $db.mv ENGINE = MergeTree ORDER BY x DEFINER = ${p}_mv SQL SECURITY DEFINER AS SELECT x FROM $db.missing; -- { serverError UNKNOWN_TABLE }
CREATE MATERIALIZED VIEW $db.rmv_failed REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv SQL SECURITY DEFINER AS SELECT missing_column AS x; -- { serverError UNKNOWN_IDENTIFIER }
CREATE MATERIALIZED VIEW $db.rmv_grants REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv_grants SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError ACCESS_DENIED }
CREATE MATERIALIZED VIEW $db.mv_inner ENGINE = MergeTree ORDER BY y DEFINER = ${p}_mv_inner SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError UNKNOWN_IDENTIFIER }
ATTACH MATERIALIZED VIEW $db.rmv_attach UUID '$uuid_rmv' REFRESH EVERY 1 YEAR TO $db.t (x Int32) DEFINER = ${p}_attach SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError ACCESS_DENIED }
ATTACH MATERIALIZED VIEW $db.mv_attach UUID '$uuid_mv' TO $db.t_log (x JSON) DEFINER = ${p}_attach_validate SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x; -- { serverError ILLEGAL_COLUMN }
ATTACH VIEW $db.detached UUID '$uuid_view' (x Int32) DEFINER = ${p}_attach_detached SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError TABLE_ALREADY_EXISTS }
CREATE VIEW $db.v DEFINER = ${p}_exists SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError TABLE_ALREADY_EXISTS }
CREATE VIEW IF NOT EXISTS $db.v DEFINER = ${p}_if_not_exists SQL SECURITY DEFINER AS SELECT 1 AS x;
CREATE VIEW IF NOT EXISTS $db.v DEFINER = ${p}_invoker_exists SQL SECURITY INVOKER AS SELECT 1 AS x;
CREATE VIEW $db.v6 DEFINER = ${p}_invoker_failed SQL SECURITY INVOKER AS SELECT * FROM $db.missing; -- { serverError UNKNOWN_TABLE }
SET max_table_size_to_drop = 1;
CREATE OR REPLACE VIEW $db.replaced DEFINER = ${p}_invoker_replace SQL SECURITY INVOKER AS SELECT 1 AS x; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
SET max_table_size_to_drop = DEFAULT;
ALTER TABLE $db.t MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_engine; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE $db.missing MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_missing; -- { serverError UNKNOWN_TABLE }
ALTER TABLE $db.missing MODIFY SQL SECURITY INVOKER DEFINER = ${p}_alter_invoker_missing; -- { serverError UNKNOWN_TABLE }
ALTER TABLE $db.t MODIFY SQL SECURITY DEFINER DEFINER = ${p}_twice, MODIFY SQL SECURITY DEFINER DEFINER = ${p}_twice; -- { serverError NOT_IMPLEMENTED }
CREATE MATERIALIZED VIEW $memory_db.rmv REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv_untracked SQL SECURITY DEFINER AS SELECT 1 AS x; -- { serverError INCORRECT_QUERY }
ATTACH MATERIALIZED VIEW $memory_db.mv_attach TO $db.t_log (x JSON) DEFINER = ${p}_memory_attach SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x; -- { serverError ILLEGAL_COLUMN }
CREATE MATERIALIZED VIEW $memory_db.mv_validate TO $db.t_log (x JSON) DEFINER = ${p}_memory_validate SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x; -- { serverError ILLEGAL_COLUMN }
SELECT groupArray(replaceOne(name, '${p}_', '')) FROM (SELECT name FROM system.users WHERE startsWith(name, '${p}_') AND endsWith(name, ':definer') ORDER BY name);
EOF

echo "-- a partly applied ALTER keeps the clone its view refers to"
${CLICKHOUSE_CLIENT} <<EOF
ALTER TABLE $memory_db.v3 MODIFY SQL SECURITY DEFINER DEFINER = ${p}_partial, UPDATE x = 1 WHERE 1; -- { serverError NOT_IMPLEMENTED }
SELECT countSubstrings(create_table_query, '${p}_partial:definer') > 0, (SELECT count() FROM system.users WHERE name = '${p}_partial:definer') FROM system.tables WHERE database = '$memory_db' AND name = 'v3';
SELECT x FROM $memory_db.v3;
ALTER TABLE $memory_db.v4 MODIFY SQL SECURITY INVOKER DEFINER = ${p}_partial_invoker, UPDATE x = 1 WHERE 1; -- { serverError NOT_IMPLEMENTED }
SELECT countSubstrings(create_table_query, '${p}_partial_invoker:definer') > 0, (SELECT count() FROM system.users WHERE name = '${p}_partial_invoker:definer') FROM system.tables WHERE database = '$memory_db' AND name = 'v4';
DROP DATABASE $memory_db;
DROP USER IF EXISTS ${user_list}${clone_list%, };
EOF
