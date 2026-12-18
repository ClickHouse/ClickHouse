#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A full-definition ATTACH MATERIALIZED VIEW validates the SELECT query like CREATE does, in clickhouse-local.
# The server refuses it.

user="user05836_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF2
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE $db.src (a String, b String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE $db.dst (a String, b String) ENGINE = MergeTree ORDER BY tuple();
GRANT SELECT, INSERT ON $db.dst TO $user;
GRANT CREATE VIEW, DROP VIEW ON $db.mv TO $user;
EOF2

# The SELECT outputs a column which is not in the target table.
${CLICKHOUSE_LOCAL} --query "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.src (a String, b String) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE d.dst (a String, b String) ENGINE = MergeTree ORDER BY tuple();
    ATTACH MATERIALIZED VIEW d.mv UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' TO d.dst (a String, b String)
    AS SELECT a, b AS c FROM d.src" 2>&1 | grep -o -m1 "THERE_IS_NO_COLUMN"

# Privileges on the tables in the SELECT are required for CREATE.
${CLICKHOUSE_CLIENT} --user "$user" --query "
    CREATE MATERIALIZED VIEW $db.mv TO $db.dst (a String, b String) AS SELECT a, b FROM $db.src" 2>&1 | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} --user "$user" --query "
    ATTACH MATERIALIZED VIEW $db.mv UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' TO $db.dst (a String, b String)
    AS SELECT a, b FROM $db.src" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED"

${CLICKHOUSE_CLIENT} --query "DROP USER $user"
