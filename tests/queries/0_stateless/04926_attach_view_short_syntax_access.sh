#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: ON CLUSTER is not allowed in a Replicated database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user04926_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.src (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE $db.dst (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE $db.tbl (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO $db.src VALUES (7);
CREATE VIEW $db.v AS SELECT k FROM $db.src;
CREATE MATERIALIZED VIEW $db.mv TO $db.dst SQL SECURITY NONE AS SELECT k FROM $db.src;
DETACH VIEW $db.v;
DETACH VIEW $db.mv;
DETACH TABLE $db.tbl;

DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT SELECT, CREATE VIEW ON $db.* TO $user;
GRANT ALLOW SQL SECURITY NONE ON *.* TO $user;
EOF

denied() { grep -q "grant CREATE TABLE ON .*ACCESS_DENIED" && echo "ACCESS_DENIED" || echo "NO ERROR"; }

${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH VIEW $db.v" 2>&1 | denied
${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH MATERIALIZED VIEW $db.mv" 2>&1 | denied
${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH VIEW $db.v ON CLUSTER test_shard_localhost" 2>&1 | denied
${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH TABLE $db.v" 2>&1 | denied

json=$(${CLICKHOUSE_CLIENT} --query "SELECT parseQueryToJSON('ATTACH VIEW $db.v ON CLUSTER test_shard_localhost')" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); d["columns_list"]={"type":"Columns definition"}; print(json.dumps(d))')
echo "$json" | ${CLICKHOUSE_CLIENT} --user "$user" --dialect clickhouse_json --enable_json_ast_dialect 1 2>&1 | denied

${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = '$db' AND name IN ('v', 'mv', 'tbl')"

${CLICKHOUSE_CLIENT} --query "GRANT CREATE TABLE ON $db.* TO $user"
${CLICKHOUSE_CLIENT} --query "GRANT CLUSTER ON *.* TO $user"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT ON $db.* FROM $user"
${CLICKHOUSE_CLIENT} --query "REVOKE ALLOW SQL SECURITY NONE ON *.* FROM $user"
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none --query "ATTACH VIEW $db.v ON CLUSTER test_shard_localhost"
${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH MATERIALIZED VIEW $db.mv"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM $db.v"
${CLICKHOUSE_CLIENT} --user "$user" --query "ATTACH VIEW $db.tbl" 2>&1 | grep -q "INCORRECT_QUERY" && echo "INCORRECT_QUERY" || echo "NO ERROR"

${CLICKHOUSE_CLIENT} --query "DETACH VIEW $db.mv"
${CLICKHOUSE_CLIENT} --query "ATTACH MATERIALIZED VIEW $db.mv ON CLUSTER test_shard_localhost SETTINGS distributed_ddl_output_mode = 'none'"

${CLICKHOUSE_CLIENT} <<EOF
SELECT name FROM system.tables WHERE database = '$db' AND name IN ('v', 'mv', 'tbl') ORDER BY name;
DROP USER $user;
DROP VIEW $db.v;
DROP VIEW $db.mv;
ATTACH TABLE $db.tbl;
DROP TABLE $db.tbl;
DROP TABLE $db.dst;
DROP TABLE $db.src;
EOF
