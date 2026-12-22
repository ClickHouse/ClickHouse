#!/usr/bin/env bash
# Tags: zookeeper
# Tag zookeeper: `ON CLUSTER` queries use the distributed DDL queue.

# With `allow_materialized_view_with_bad_select`, a materialized view is accepted when its `TO` table or a source table
# does not exist yet, or when its query cannot be analyzed. The rights for the tables that its query reads are still checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
S="--allow_materialized_view_with_bad_select=1"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT CREATE TABLE, CREATE VIEW ON ${db}.* TO ${user};
GRANT TABLE ENGINE ON MergeTree TO ${user};
GRANT CLUSTER ON *.* TO ${user};
GRANT SELECT ON ${db}.src TO ${user};
GRANT SELECT(a) ON ${db}.cols TO ${user};
GRANT SELECT ON ${db}.future TO ${user};
GRANT SELECT, INSERT ON ${db}.dst TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_ok TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_secret TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_attach TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_definer TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_cols TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_cluster TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_refresh TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_refresh_ok TO ${user};
GRANT SELECT, INSERT ON ${db}.dst_off TO ${user};
CREATE TABLE ${db}.secret (a String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ${db}.src (a String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ${db}.cols (a String, b String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ${db}.dst (a String) ENGINE = MergeTree ORDER BY a;
"

# Prints the grant that the query of the user lacks, the error code, or `accepted`. The other arguments go to the client.
function create()
{
    local output query=$1
    shift
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --send_logs_level=none "$@" -q "${query}" 2>&1)
    if [ -z "${output}" ]; then
        echo 'accepted'
    else
        echo "${output}" | grep -o -m1 -E 'grant [A-Z ]+(\([a-z, ]+\))? ON [A-Za-z0-9_]+\.[A-Za-z0-9_]+' \
            || echo "${output}" | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()' | grep . \
            || echo "${output}"
    fi
}

echo '--- the user has SELECT on the source, the TO table does not exist yet'
create "CREATE MATERIALIZED VIEW ${db}.mv_ok TO ${db}.dst_ok (a String) AS SELECT a FROM ${db}.src" $S

echo '--- the user has no SELECT on the source, the TO table does not exist yet'
create "CREATE MATERIALIZED VIEW ${db}.mv_secret TO ${db}.dst_secret (a String) AS SELECT a FROM ${db}.secret" $S
create "ATTACH MATERIALIZED VIEW ${db}.mv_attach UUID '$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")' TO ${db}.dst_attach (a String) AS SELECT a FROM ${db}.secret" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_definer TO ${db}.dst_definer (a String) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT a FROM ${db}.secret" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_cluster ON CLUSTER test_shard_localhost TO ${db}.dst_cluster (a String) AS SELECT a FROM ${db}.secret" $S --distributed_ddl_output_mode=throw

echo '--- the source does not exist yet, the grant is checked by its name'
create "CREATE MATERIALIZED VIEW ${db}.mv_later TO ${db}.dst (a String) AS SELECT a FROM ${db}.later" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_future TO ${db}.dst (a String) AS SELECT a FROM ${db}.future" $S

echo '--- the query cannot be analyzed'
create "CREATE MATERIALIZED VIEW ${db}.mv_bad TO ${db}.dst (a String) AS SELECT a, nope FROM ${db}.secret" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_join TO ${db}.dst (a String) AS SELECT f.a AS a FROM ${db}.future AS f INNER JOIN ${db}.secret AS s ON f.a = s.a" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_inner (a String) ENGINE = MergeTree ORDER BY a AS SELECT f.a AS a FROM ${db}.future AS f INNER JOIN ${db}.secret AS s ON f.a = s.a" $S

echo '--- a grant on a column is enough when the query can be analyzed, else the grant on the table is needed'
create "CREATE MATERIALIZED VIEW ${db}.mv_cols TO ${db}.dst_cols (a String) AS SELECT a FROM ${db}.cols" $S
create "CREATE MATERIALIZED VIEW ${db}.mv_cols_later TO ${db}.dst (a String) AS SELECT c.a AS a FROM ${db}.cols AS c INNER JOIN ${db}.future AS f ON c.a = f.a" $S

echo '--- refreshable views'
create "CREATE MATERIALIZED VIEW ${db}.rmv_secret REFRESH EVERY 1 YEAR APPEND TO ${db}.dst_refresh (a String) EMPTY AS SELECT a FROM ${db}.secret" $S
create "CREATE MATERIALIZED VIEW ${db}.rmv_ok REFRESH EVERY 1 YEAR APPEND TO ${db}.dst_refresh_ok (a String) EMPTY AS SELECT a FROM ${db}.src" $S

echo '--- without the setting'
create "CREATE MATERIALIZED VIEW ${db}.mv_off TO ${db}.dst_off (a String) AS SELECT a FROM ${db}.src"

echo '--- the views that exist'
${CLICKHOUSE_CLIENT} -q "
SELECT name FROM system.tables
WHERE database = currentDatabase() AND (startsWith(name, 'mv_') OR startsWith(name, 'rmv_'))
ORDER BY name"

echo '--- the rows that are inserted into secret and later do not reach the tables of the user'
${CLICKHOUSE_CLIENT} --user "${user}" -q "
CREATE TABLE ${db}.dst_secret (a String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ${db}.dst_attach (a String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE ${db}.dst_definer (a String) ENGINE = MergeTree ORDER BY a;
"
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${db}.secret VALUES ('secret')"
${CLICKHOUSE_CLIENT} -q "
CREATE TABLE ${db}.later (a String) ENGINE = MergeTree ORDER BY a;
INSERT INTO ${db}.later VALUES ('later');
"
${CLICKHOUSE_CLIENT} --user "${user}" -q "
SELECT (SELECT count() FROM ${db}.dst_secret), (SELECT count() FROM ${db}.dst_attach), (SELECT count() FROM ${db}.dst_definer),
    (SELECT count() FROM ${db}.dst)"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS ${db}.mv_ok;
DROP TABLE IF EXISTS ${db}.mv_secret;
DROP TABLE IF EXISTS ${db}.mv_attach;
DROP TABLE IF EXISTS ${db}.mv_definer;
DROP TABLE IF EXISTS ${db}.mv_cluster;
DROP TABLE IF EXISTS ${db}.mv_later;
DROP TABLE IF EXISTS ${db}.mv_future;
DROP TABLE IF EXISTS ${db}.mv_bad;
DROP TABLE IF EXISTS ${db}.mv_join;
DROP TABLE IF EXISTS ${db}.mv_inner;
DROP TABLE IF EXISTS ${db}.mv_cols;
DROP TABLE IF EXISTS ${db}.mv_cols_later;
DROP TABLE IF EXISTS ${db}.rmv_secret;
DROP TABLE IF EXISTS ${db}.rmv_ok;
DROP TABLE IF EXISTS ${db}.mv_off;
DROP TABLE ${db}.dst_secret;
DROP TABLE ${db}.dst_attach;
DROP TABLE ${db}.dst_definer;
DROP TABLE ${db}.later;
DROP TABLE ${db}.dst;
DROP TABLE ${db}.cols;
DROP TABLE ${db}.src;
DROP TABLE ${db}.secret;
DROP USER ${user};
"
