#!/usr/bin/env bash
# Tags: zookeeper
# Tag zookeeper: `ON CLUSTER` queries use the distributed DDL queue.

# The hosts of `RESTORE ... ON CLUSTER` create a materialized view without the user, so the initiator checks the rights
# for the tables that the query of the view reads, as a restore without `ON CLUSTER` and `CREATE ... ON CLUSTER` do.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
cluster="ON CLUSTER test_shard_localhost"

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT CLUSTER ON *.* TO ${user};
GRANT READ, WRITE ON DISK TO ${user};
GRANT CREATE TABLE, CREATE VIEW ON ${db}.* TO ${user};
GRANT TABLE ENGINE ON MergeTree TO ${user};
GRANT SELECT, INSERT, BACKUP ON ${db}.src TO ${user};
GRANT SELECT, BACKUP ON ${db}.other TO ${user};
GRANT BACKUP ON ${db}.mv TO ${user};
GRANT BACKUP ON ${db}.mv2 TO ${user};
GRANT BACKUP ON ${db}.rmv TO ${user};
GRANT BACKUP ON ${db}.mvu TO ${user};
GRANT BACKUP ON ${db}.cols TO ${user};
GRANT SELECT(x) ON ${db}.cols TO ${user};
GRANT SELECT, INSERT ON ${db}.sink TO ${user};
GRANT SELECT ON ${db}.missing TO ${user};
GRANT INSERT ON ${db}.r_src TO ${user};
CREATE TABLE ${db}.src (x UInt32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.secret (x UInt32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.other (x UInt32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.sink (x UInt32) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.cols (x UInt32, y UInt32) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW ${db}.mv TO ${db}.sink AS SELECT x FROM ${db}.src;
CREATE MATERIALIZED VIEW ${db}.mvu TO ${db}.sink AS SELECT x FROM ${db}.src UNION ALL SELECT x FROM ${db}.cols;
CREATE MATERIALIZED VIEW ${db}.mv2 TO ${db}.sink AS SELECT s.x AS x FROM ${db}.src AS s INNER JOIN ${db}.other AS o ON s.x = o.x;
-- APPEND: without it, the definer of the view needs SELECT on every table of the database of its target.
CREATE MATERIALIZED VIEW ${db}.rmv REFRESH EVERY 1 YEAR APPEND TO ${db}.sink EMPTY
    DEFINER = ${user} SQL SECURITY DEFINER AS SELECT x FROM ${db}.src;
INSERT INTO ${db}.src VALUES (1);
"

# The user renames the tables in the backups, so the restored views read `secret`, on which the user has no grant.
${CLICKHOUSE_CLIENT} --user "${user}" -q "
BACKUP TABLE ${db}.mv, TABLE ${db}.src AS ${db}.secret TO $(backup b1) FORMAT Null;
BACKUP TABLE ${db}.mv2, TABLE ${db}.src AS ${db}.missing, TABLE ${db}.other AS ${db}.secret TO $(backup b2) FORMAT Null;
BACKUP TABLE ${db}.rmv, TABLE ${db}.src AS ${db}.secret TO $(backup b3) FORMAT Null;
BACKUP TABLE ${db}.src, TABLE ${db}.mv TO $(backup b0) FORMAT Null;
BACKUP TABLE ${db}.mvu TO $(backup b4) FORMAT Null;
BACKUP TABLE ${db}.mvu, TABLE ${db}.cols AS ${db}.secret TO $(backup b5) FORMAT Null;
"

# Prints the grant that the query of the user lacks, or `restored`. The other arguments go to the client.
function restore()
{
    local output query=$1
    shift
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode throw "$@" -q "${query}" 2>&1)
    if [ -z "${output}" ]; then
        echo 'restored'
    else
        echo "${output}" | grep -o -m1 -E 'grant [A-Z ]+(\([a-z, ]+\))? ON [A-Za-z0-9_]+\.[A-Za-z0-9_]+' || echo "${output}"
    fi
}

echo '--- a restore without ON CLUSTER and CREATE ... ON CLUSTER are refused'
restore "RESTORE TABLE ${db}.mv AS ${db}.r_local FROM $(backup b1) FORMAT Null"
restore "CREATE MATERIALIZED VIEW ${db}.r_create ${cluster} TO ${db}.sink AS SELECT x FROM ${db}.secret"

echo '--- RESTORE ... ON CLUSTER is refused'
restore "RESTORE TABLE ${db}.mv AS ${db}.r_cluster ${cluster} FROM $(backup b1) FORMAT Null"
# The initiator has no table `missing`, so the query cannot be analyzed, and every table that it names is checked.
restore "RESTORE TABLE ${db}.mv2 AS ${db}.r_decoy ${cluster} FROM $(backup b2) FORMAT Null"
restore "RESTORE TABLE ${db}.rmv AS ${db}.r_rmv ${cluster} FROM $(backup b3) FORMAT Null"

echo '--- no view was created'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, 'r_')"

echo '--- a view over a table restored with it needs SELECT on that table, as without ON CLUSTER'
restore "RESTORE TABLE ${db}.src AS ${db}.r_src, TABLE ${db}.mv AS ${db}.r_mv_self ${cluster} FROM $(backup b0) FORMAT Null"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.r_src TO ${user}"
restore "RESTORE TABLE ${db}.src AS ${db}.r_src, TABLE ${db}.mv AS ${db}.r_mv_self ${cluster} FROM $(backup b0) FORMAT Null"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT count() FROM ${db}.r_src"

echo '--- a view with UNION ALL needs SELECT on the columns that it reads, and only on them, as without ON CLUSTER'
# In b5 the second query of the union reads secret.
restore "RESTORE TABLE ${db}.mvu AS ${db}.r_union_secret_local FROM $(backup b5) FORMAT Null"
restore "RESTORE TABLE ${db}.mvu AS ${db}.r_union_secret ${cluster} FROM $(backup b5) FORMAT Null"
restore "RESTORE TABLE ${db}.mvu AS ${db}.r_union_local FROM $(backup b4) FORMAT Null"
restore "RESTORE TABLE ${db}.mvu AS ${db}.r_union ${cluster} FROM $(backup b4) FORMAT Null"

echo '--- with SELECT on secret, the views are restored on the cluster'
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.secret TO ${user}"
restore "RESTORE TABLE ${db}.mv AS ${db}.r_cluster_ok ${cluster} FROM $(backup b1) FORMAT Null"
restore "RESTORE TABLE ${db}.mv2 AS ${db}.r_decoy_ok ${cluster} FROM $(backup b2) FORMAT Null"
restore "RESTORE TABLE ${db}.rmv AS ${db}.r_rmv_ok ${cluster} FROM $(backup b3) FORMAT Null"

echo '--- the view restored from the backup sends the rows of secret to sink'
# r_decoy_ok reads the absent table missing, and the first refresh of r_rmv_ok reads secret at any time: drop both.
${CLICKHOUSE_CLIENT} -q "DROP TABLE ${db}.r_decoy_ok; DROP TABLE ${db}.r_rmv_ok; INSERT INTO ${db}.secret VALUES (42);"
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT count() FROM ${db}.sink WHERE x = 42"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE ${db}.r_cluster_ok;
DROP TABLE ${db}.r_union;
DROP TABLE ${db}.r_union_local;
DROP TABLE ${db}.r_mv_self;
DROP TABLE ${db}.r_src;
DROP TABLE ${db}.mvu;
DROP TABLE ${db}.rmv;
DROP TABLE ${db}.mv2;
DROP TABLE ${db}.mv;
DROP TABLE ${db}.sink;
DROP TABLE ${db}.other;
DROP TABLE ${db}.cols;
DROP TABLE ${db}.secret;
DROP TABLE ${db}.src;
DROP USER ${user};
"
