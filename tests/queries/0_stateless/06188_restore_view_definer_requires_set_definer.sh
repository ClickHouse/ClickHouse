#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag zookeeper: `RESTORE ... ON CLUSTER` uses the distributed DDL queue.
# Tag no-replicated-database: a query reaching a `Replicated` database as an `ON CLUSTER` entry is refused
# outright - `It's not initial query. ON CLUSTER is not allowed for Replicated database.`

# A view with `SQL SECURITY DEFINER` runs its query as the definer, so creating one for somebody else
# needs `SET DEFINER` on that user, which `InterpreterCreateQuery::processSQLSecurityOption` requires of
# an ordinary `CREATE`. The hosts of `RESTORE ... ON CLUSTER` create the restored tables without the
# user, so that check cannot fire there, and the initiator has to require the grant instead -- as it
# does for the engines the hosts will create.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="restorer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
cluster="ON CLUSTER test_shard_localhost"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${definer}, ${user}"
${CLICKHOUSE_CLIENT} -m -q "
CREATE USER ${definer}, ${user} IDENTIFIED WITH no_password;

CREATE TABLE ${db}.secret (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.target (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO ${db}.secret VALUES (42);
GRANT SELECT ON ${db}.secret TO ${definer};

-- The restoring user may not read \`secret\` and may not act as \`${definer}\`.
CREATE VIEW ${db}.v_foreign DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT x FROM ${db}.secret;
CREATE MATERIALIZED VIEW ${db}.mv_foreign TO ${db}.target
    DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT x FROM ${db}.secret;
CREATE VIEW ${db}.v_own DEFINER = ${user} SQL SECURITY DEFINER AS SELECT 1 AS x;

-- Not a property of views: any engine that declares \`supports_sql_security\` carries a definer, and the
-- check of a restored definition is made for every engine, not only in its view branch.
CREATE TABLE ${db}.runner (query String, database String) ENGINE = QueryRunner
    SETTINGS mode = 'synchronous', threads = 1 DEFINER = ${definer} SQL SECURITY DEFINER;

GRANT CREATE VIEW, CREATE TABLE, SHOW TABLES, SHOW COLUMNS ON ${db}.* TO ${user};
GRANT SELECT, INSERT ON ${db}.target TO ${user};
GRANT TABLE ENGINE ON QueryRunner TO ${user};
GRANT CLUSTER ON *.* TO ${user};
GRANT READ ON DISK TO ${user};

BACKUP TABLE ${db}.v_foreign, TABLE ${db}.mv_foreign, TABLE ${db}.v_own, TABLE ${db}.runner
    TO ${backup} FORMAT Null;
"

# Prints the grant the query needed, or `accepted`. An unexpected error is printed whole, so that a
# failure of this test says what went wrong. Success is the exit status, not the absence of output: a
# query that reaches the cluster prints a status row per host, which `--distributed_ddl_output_mode
# throw` is set for - it is what turns a failure on a host into an exception here.
#
# The entry format is held below `DDLLogEntry::INITIATOR_USER_VERSION` so the entry carries no user and
# the hosts run without one, which is the case this test is about. A host that had the user would check
# `SELECT` on the tables a restored materialized view reads, which the restoring user is not granted on
# purpose, so the restore that the `SET DEFINER` grant lets through would be denied for another reason.
function as_user()
{
    local output
    if output=$(${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode throw \
        --distributed_ddl_entry_format_version 7 -q "$1" 2>&1 >/dev/null)
    then
        echo 'accepted'
    elif echo "${output}" | grep -q 'SET DEFINER'; then
        echo 'needs SET DEFINER'
    else
        echo "${output}"
    fi
}

echo '--- a view whose definer the restoring user may not act as, locally and on the cluster'
as_user "RESTORE TABLE ${db}.v_foreign AS ${db}.r_view_local FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.v_foreign AS ${db}.r_view_cluster ${cluster} FROM ${backup} FORMAT Null"

echo '--- the same for a materialized view, which the hosts would run on every insert'
as_user "RESTORE TABLE ${db}.mv_foreign AS ${db}.r_mv_local FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.mv_foreign AS ${db}.r_mv_cluster ${cluster} FROM ${backup} FORMAT Null"

echo '--- and for a table engine that carries a definer of its own'
as_user "RESTORE TABLE ${db}.runner AS ${db}.r_runner_local FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.runner AS ${db}.r_runner_cluster ${cluster} FROM ${backup} FORMAT Null"

echo '--- nothing was restored'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '${db}' AND startsWith(name, 'r_')"

echo '--- a view whose stored definer is the restoring user needs nothing beyond CREATE VIEW'
as_user "RESTORE TABLE ${db}.v_own AS ${db}.r_own_local FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.v_own AS ${db}.r_own_cluster ${cluster} FROM ${backup} FORMAT Null"

echo '--- and on a CREATE ON CLUSTER, the other caller of the same resolution'
as_user "CREATE VIEW ${db}.c_foreign ${cluster} DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT 1 AS x"

echo '--- with the grant, all of them go through'
${CLICKHOUSE_CLIENT} -q "GRANT SET DEFINER ON ${definer} TO ${user}"
as_user "RESTORE TABLE ${db}.v_foreign AS ${db}.r_view_granted ${cluster} FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.mv_foreign AS ${db}.r_mv_granted ${cluster} FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.runner AS ${db}.r_runner_granted_local FROM ${backup} FORMAT Null"
as_user "RESTORE TABLE ${db}.runner AS ${db}.r_runner_granted_cluster ${cluster} FROM ${backup} FORMAT Null"
as_user "CREATE VIEW ${db}.c_foreign ${cluster} DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT 1 AS x"
${CLICKHOUSE_CLIENT} -q "
SELECT name, definer FROM system.tables WHERE database = '${db}'
    AND name IN ('r_view_granted', 'r_mv_granted', 'r_runner_granted_local', 'r_runner_granted_cluster')
    ORDER BY name
" | sed "s/${definer}/<definer>/"

${CLICKHOUSE_CLIENT} -m -q "
DROP TABLE ${db}.c_foreign SYNC;
DROP TABLE ${db}.r_runner_granted_cluster SYNC;
DROP TABLE ${db}.r_runner_granted_local SYNC;
DROP TABLE ${db}.r_mv_granted SYNC;
DROP TABLE ${db}.r_view_granted SYNC;
DROP TABLE ${db}.r_own_cluster SYNC;
DROP TABLE ${db}.r_own_local SYNC;
DROP TABLE ${db}.runner SYNC;
DROP TABLE ${db}.mv_foreign SYNC;
DROP TABLE ${db}.v_own SYNC;
DROP TABLE ${db}.v_foreign SYNC;
DROP TABLE ${db}.target SYNC;
DROP TABLE ${db}.secret SYNC;
DROP USER ${definer}, ${user};
"
