#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage,
# and `CREATE ... ON CLUSTER` is not allowed in a `Replicated` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ephemeral definer is stored as a clone `<user>:definer`. A statement that fails or creates nothing leaves none.

db=${CLICKHOUSE_DATABASE}
memory_db="${CLICKHOUSE_DATABASE}_memory"
p="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
users="engine missing_source mv rmv rmv_grants mv_inner attach attach_validate attach_detached exists if_not_exists invoker_exists invoker_failed invoker_replace alter_engine alter_missing alter_invoker_missing twice rmv_untracked memory_attach memory_validate view alter refreshable superseded final untracked untracked_alter partial partial_invoker on_cluster alter_on_cluster handler invoker invoker_replaced invoker_temporary alter_invoker"

clones()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT groupArray(replaceOne(name, '${p}_', '')) FROM (SELECT name FROM system.users WHERE startsWith(name, '${p}_') AND endsWith(name, ':definer') ORDER BY name)"
}

error()
{
    local code
    code=$(${CLICKHOUSE_CLIENT} "${@:2}" -q "$1" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()')
    echo "${code:-OK}"
}

for u in $users; do
    ${CLICKHOUSE_CLIENT} -q "CREATE USER ${p}_$u IN memory"
done
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON $db.* TO ${p}_refreshable"
${CLICKHOUSE_CLIENT} -q "GRANT TABLE ENGINE ON Memory TO ${p}_refreshable"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t (x Int32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.t_log (x String) ENGINE = Log;
CREATE TABLE $db.replaced (x Int32) ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.replaced VALUES (1);
CREATE TABLE $db.detached (x Int32) ENGINE = Memory;
DETACH TABLE $db.detached;
CREATE VIEW $db.v AS SELECT 1 AS x;
CREATE VIEW $db.v2 AS SELECT 1 AS x;
CREATE VIEW $db.v_on_cluster AS SELECT 1 AS x;
CREATE VIEW $db.v_invoker AS SELECT 1 AS x;
CREATE DATABASE $memory_db ENGINE = Memory;
CREATE VIEW $memory_db.v AS SELECT 1 AS x;
CREATE VIEW $memory_db.v3 AS SELECT 1 AS x;
CREATE VIEW $memory_db.v4 AS SELECT 1 AS x;
EOF

echo "-- failed statements"
error "CREATE TABLE $db.t2 (x Int32) ENGINE = MergeTree ORDER BY x DEFINER = ${p}_engine SQL SECURITY DEFINER"
error "CREATE VIEW $db.v4 DEFINER = ${p}_missing_source SQL SECURITY DEFINER AS SELECT * FROM $db.missing"
error "CREATE MATERIALIZED VIEW $db.mv ENGINE = MergeTree ORDER BY x DEFINER = ${p}_mv SQL SECURITY DEFINER AS SELECT x FROM $db.missing"
error "CREATE MATERIALIZED VIEW $db.rmv_failed REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv SQL SECURITY DEFINER AS SELECT missing_column AS x"
error "CREATE MATERIALIZED VIEW $db.rmv_grants REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv_grants SQL SECURITY DEFINER AS SELECT 1 AS x"
error "CREATE MATERIALIZED VIEW $db.mv_inner ENGINE = MergeTree ORDER BY y DEFINER = ${p}_mv_inner SQL SECURITY DEFINER AS SELECT 1 AS x"
error "ATTACH MATERIALIZED VIEW $db.rmv_attach UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' REFRESH EVERY 1 YEAR TO $db.t (x Int32) DEFINER = ${p}_attach SQL SECURITY DEFINER AS SELECT 1 AS x"
error "ATTACH MATERIALIZED VIEW $db.mv_attach UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' TO $db.t_log (x JSON) DEFINER = ${p}_attach_validate SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x"
error "ATTACH VIEW $db.detached UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' (x Int32) DEFINER = ${p}_attach_detached SQL SECURITY DEFINER AS SELECT 1 AS x"
error "CREATE VIEW $db.v DEFINER = ${p}_exists SQL SECURITY DEFINER AS SELECT 1 AS x"
error "CREATE VIEW IF NOT EXISTS $db.v DEFINER = ${p}_if_not_exists SQL SECURITY DEFINER AS SELECT 1 AS x"
error "CREATE VIEW IF NOT EXISTS $db.v DEFINER = ${p}_invoker_exists SQL SECURITY INVOKER AS SELECT 1 AS x"
error "CREATE VIEW $db.v6 DEFINER = ${p}_invoker_failed SQL SECURITY INVOKER AS SELECT * FROM $db.missing"
error "CREATE OR REPLACE VIEW $db.replaced DEFINER = ${p}_invoker_replace SQL SECURITY INVOKER AS SELECT 1 AS x" --max_table_size_to_drop 1
error "ALTER TABLE $db.t MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_engine"
error "ALTER TABLE $db.missing MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_missing"
error "ALTER TABLE $db.missing MODIFY SQL SECURITY INVOKER DEFINER = ${p}_alter_invoker_missing"
error "ALTER TABLE $db.t MODIFY SQL SECURITY DEFINER DEFINER = ${p}_twice, MODIFY SQL SECURITY DEFINER DEFINER = ${p}_twice"
error "CREATE MATERIALIZED VIEW $memory_db.rmv REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_rmv_untracked SQL SECURITY DEFINER AS SELECT 1 AS x"
error "ATTACH MATERIALIZED VIEW $memory_db.mv_attach TO $db.t_log (x JSON) DEFINER = ${p}_memory_attach SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x"
error "CREATE MATERIALIZED VIEW $memory_db.mv_validate TO $db.t_log (x JSON) DEFINER = ${p}_memory_validate SQL SECURITY DEFINER AS SELECT '{}'::JSON AS x"
clones

echo "-- created and altered objects"
${CLICKHOUSE_CLIENT} <<EOF
CREATE VIEW $db.view DEFINER = ${p}_view SQL SECURITY DEFINER AS SELECT 1 AS x;
ALTER TABLE $db.v MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter;
ALTER TABLE $db.v2 MODIFY SQL SECURITY DEFINER DEFINER = ${p}_superseded, MODIFY SQL SECURITY DEFINER DEFINER = ${p}_final;
CREATE MATERIALIZED VIEW $db.rmv REFRESH EVERY 1 YEAR ENGINE = Memory EMPTY DEFINER = ${p}_refreshable SQL SECURITY DEFINER AS SELECT 1 AS x;
CREATE VIEW $memory_db.view DEFINER = ${p}_untracked SQL SECURITY DEFINER AS SELECT 1 AS x;
ALTER TABLE $memory_db.v MODIFY SQL SECURITY DEFINER DEFINER = ${p}_untracked_alter;
CREATE VIEW $db.on_cluster ON CLUSTER test_shard_localhost DEFINER = ${p}_on_cluster SQL SECURITY DEFINER AS SELECT 1 AS x FORMAT Null;
ALTER TABLE $db.v_on_cluster ON CLUSTER test_shard_localhost MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_on_cluster FORMAT Null;
CREATE HANDLER h_${p} URL '/${p}' DEFINER = ${p}_handler SQL SECURITY DEFINER AS SELECT 1;
CREATE VIEW $db.invoker DEFINER = ${p}_invoker SQL SECURITY INVOKER AS SELECT 1 AS x;
CREATE VIEW $db.invoker_replayed DEFINER = \`${p}_invoker:definer\` SQL SECURITY INVOKER AS SELECT 1 AS x;
CREATE OR REPLACE VIEW $db.invoker_replaced DEFINER = ${p}_invoker_replaced SQL SECURITY INVOKER AS SELECT 1 AS x;
CREATE TEMPORARY VIEW invoker_temporary DEFINER = ${p}_invoker_temporary SQL SECURITY INVOKER AS SELECT 1 AS x;
ALTER TABLE $db.v_invoker MODIFY SQL SECURITY DEFINER DEFINER = ${p}_alter_invoker, MODIFY SQL SECURITY INVOKER DEFINER = ${p}_alter_invoker;
SYSTEM REFRESH VIEW $db.rmv;
SYSTEM WAIT VIEW $db.rmv;
EOF
clones
${CLICKHOUSE_CLIENT} -q "SELECT sum(x) FROM (SELECT x FROM $db.view UNION ALL SELECT x FROM $db.v UNION ALL SELECT x FROM $db.v2 UNION ALL SELECT x FROM $db.rmv UNION ALL SELECT x FROM $memory_db.view UNION ALL SELECT x FROM $memory_db.v UNION ALL SELECT x FROM $db.on_cluster UNION ALL SELECT x FROM $db.v_on_cluster)"

echo "-- a partly applied ALTER keeps the clone its view refers to"
error "ALTER TABLE $memory_db.v3 MODIFY SQL SECURITY DEFINER DEFINER = ${p}_partial, UPDATE x = 1 WHERE 1"
${CLICKHOUSE_CLIENT} -q "SELECT countSubstrings(create_table_query, '${p}_partial:definer') > 0, (SELECT count() FROM system.users WHERE name = '${p}_partial:definer') FROM system.tables WHERE database = '$memory_db' AND name = 'v3'"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $memory_db.v3"
error "ALTER TABLE $memory_db.v4 MODIFY SQL SECURITY INVOKER DEFINER = ${p}_partial_invoker, UPDATE x = 1 WHERE 1"
${CLICKHOUSE_CLIENT} -q "SELECT countSubstrings(create_table_query, '${p}_partial_invoker:definer') > 0, (SELECT count() FROM system.users WHERE name = '${p}_partial_invoker:definer') FROM system.tables WHERE database = '$memory_db' AND name = 'v4'"

echo "-- a failed statement keeps a clone that an object refers to"
error "CREATE VIEW $db.v5 DEFINER = ${p}_view SQL SECURITY DEFINER AS SELECT * FROM $db.missing"
${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.view"

echo "-- dropping the objects collects their clones, as before"
${CLICKHOUSE_CLIENT} -q "DROP TABLE $db.view, $db.v, $db.v2, $db.rmv, $db.on_cluster, $db.v_on_cluster, $db.invoker, $db.invoker_replayed, $db.invoker_replaced, $db.v_invoker"
${CLICKHOUSE_CLIENT} -q "DROP HANDLER h_${p}"
clones

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $memory_db"
for u in $users; do
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${p}_$u, \`${p}_$u:definer\`"
done
