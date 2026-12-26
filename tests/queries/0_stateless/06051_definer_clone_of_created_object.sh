#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage,
# and `CREATE ... ON CLUSTER` is not allowed in a `Replicated` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ephemeral definer is stored as a clone `<user>:definer`. The clone of a created or altered object stays while
# the object refers to it, also when a later statement with the same definer fails.

db=${CLICKHOUSE_DATABASE}
memory_db="${CLICKHOUSE_DATABASE}_memory"
p="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
users="view alter refreshable superseded final untracked untracked_alter on_cluster alter_on_cluster handler invoker invoker_replaced invoker_temporary alter_invoker"
user_list=$(for u in $users; do printf '%s, ' "${p}_$u"; done)
clone_list=$(for u in $users; do printf '`%s:definer`, ' "${p}_$u"; done)
clones="SELECT groupArray(replaceOne(name, '${p}_', '')) FROM (SELECT name FROM system.users WHERE startsWith(name, '${p}_') AND endsWith(name, ':definer') ORDER BY name)"

${CLICKHOUSE_CLIENT} <<EOF
CREATE USER ${user_list%, } IN memory;
GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON $db.* TO ${p}_refreshable;
GRANT TABLE ENGINE ON Memory TO ${p}_refreshable;
CREATE VIEW $db.v AS SELECT 1 AS x;
CREATE VIEW $db.v2 AS SELECT 1 AS x;
CREATE VIEW $db.v_on_cluster AS SELECT 1 AS x;
CREATE VIEW $db.v_invoker AS SELECT 1 AS x;
CREATE DATABASE $memory_db ENGINE = Memory;
CREATE VIEW $memory_db.v AS SELECT 1 AS x;
EOF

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
$clones;
SELECT sum(x) FROM (SELECT x FROM $db.view UNION ALL SELECT x FROM $db.v UNION ALL SELECT x FROM $db.v2 UNION ALL SELECT x FROM $db.rmv UNION ALL SELECT x FROM $memory_db.view UNION ALL SELECT x FROM $memory_db.v UNION ALL SELECT x FROM $db.on_cluster UNION ALL SELECT x FROM $db.v_on_cluster);
EOF

echo "-- a failed statement keeps a clone that an object refers to"
${CLICKHOUSE_CLIENT} <<EOF
CREATE VIEW $db.v5 DEFINER = ${p}_view SQL SECURITY DEFINER AS SELECT * FROM $db.missing; -- { serverError UNKNOWN_TABLE }
SELECT x FROM $db.view;
EOF

echo "-- dropping the objects collects their clones, as before"
${CLICKHOUSE_CLIENT} <<EOF
DROP TABLE $db.view, $db.v, $db.v2, $db.rmv, $db.on_cluster, $db.v_on_cluster, $db.invoker, $db.invoker_replayed, $db.invoker_replaced, $db.v_invoker SYNC;
DROP HANDLER h_${p};
$clones;
DROP DATABASE $memory_db;
DROP USER IF EXISTS ${user_list}${clone_list%, };
EOF
