#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the users have fixed names

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS \`CURRENT_USER\`, \`current_user@h05978\`;
CREATE USER \`CURRENT_USER\` IDENTIFIED WITH no_password;
CREATE USER \`current_user\`@'h05978';
GRANT CREATE VIEW, SELECT ON $db.* TO \`CURRENT_USER\`;

SELECT formatQuery('CREATE VIEW v DEFINER = \`CURRENT_USER\` SQL SECURITY DEFINER AS SELECT 1');
SELECT formatQuery('CREATE VIEW v DEFINER = \`current_user\`@\'h05978\' SQL SECURITY DEFINER AS SELECT 1');
SELECT formatQuery('ALTER TABLE v MODIFY SQL SECURITY DEFINER DEFINER = \`Current_User\`');
SELECT formatQuery('CREATE VIEW v DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT 1');

CREATE TABLE $db.source (x Int64) ENGINE = Memory;
CREATE VIEW $db.v1 DEFINER = \`CURRENT_USER\` SQL SECURITY DEFINER AS SELECT 1 AS x;
CREATE MATERIALIZED VIEW $db.mv ENGINE = Memory DEFINER = \`current_user\`@'h05978' SQL SECURITY DEFINER AS SELECT x FROM $db.source;
CREATE VIEW $db.v2 SQL SECURITY INVOKER AS SELECT 2 AS x;
ALTER TABLE $db.v2 MODIFY SQL SECURITY DEFINER DEFINER = \`CURRENT_USER\`;
EOF

${CLICKHOUSE_CLIENT} --user CURRENT_USER --query "CREATE VIEW $db.v3 DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT 3 AS x"

${CLICKHOUSE_CLIENT} <<EOF
DETACH TABLE $db.v1;
ATTACH TABLE $db.v1;
DETACH TABLE $db.mv;
ATTACH TABLE $db.mv;
DETACH TABLE $db.v2;
ATTACH TABLE $db.v2;
DETACH TABLE $db.v3;
ATTACH TABLE $db.v3;

SELECT name, definer FROM system.tables WHERE database = '$db' AND name IN ('v1', 'mv', 'v2', 'v3') ORDER BY name;
SELECT * FROM $db.v1;
SELECT * FROM $db.v2;
SELECT * FROM $db.v3;

DROP TABLE $db.v1;
DROP TABLE $db.mv;
DROP TABLE $db.v2;
DROP TABLE $db.v3;
DROP USER \`CURRENT_USER\`, \`current_user@h05978\`;
EOF

# A definition stored unquoted by an earlier version fails to load with an error instead of aborting the server.
WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"

function check_stored_definer()
{
    local name=$1 create=$2 query=$3
    local dir="${WORKING_DIR}/${name}"
    $CLICKHOUSE_LOCAL --path "${dir}" -q "CREATE DATABASE db; ${create}"
    sed -i -e 's/^SQL SECURITY INVOKER$/DEFINER = CURRENT_USER SQL SECURITY DEFINER/' -e 's/^SQL SECURITY NONE$/DEFINER = CURRENT_USER SQL SECURITY DEFINER/' "${dir}/metadata/db/${name}.sql"
    echo "${name}: $($CLICKHOUSE_LOCAL --path "${dir}" -q "${query}" 2>&1 | grep -o -m 1 -F 'Cannot resolve DEFINER = CURRENT_USER')"
}

check_stored_definer v "CREATE VIEW db.v SQL SECURITY INVOKER AS SELECT 1 AS x" "SELECT * FROM db.v"
check_stored_definer mv "CREATE TABLE db.source (x Int64) ENGINE = Memory; CREATE MATERIALIZED VIEW db.mv ENGINE = Memory SQL SECURITY NONE AS SELECT x FROM db.source" "SELECT * FROM db.mv"
check_stored_definer r "CREATE TABLE db.r (query String) ENGINE = QueryRunner SQL SECURITY INVOKER" "INSERT INTO db.r VALUES ('SELECT 1')"

rm -rf "${WORKING_DIR}"
