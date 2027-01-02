#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: creates users, grants and SQL SECURITY views

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The body of a SQL SECURITY DEFINER view runs in the default database of the definer, and the body of a NONE view in the
# default database of the server. The current database of the user who reads the view does not matter.

db="${CLICKHOUSE_DATABASE}"
rdb="${CLICKHOUSE_DATABASE_1}"
u="${CLICKHOUSE_TEST_UNIQUE_NAME}"
definer="definer_${u}"
definer_db="definer_db_${u}"
definer_setting="definer_setting_${u}"
definer_mv="definer_mv_${u}"
definer_pr="definer_pr_${u}"
definer_missing="definer_missing_${u}"
reader="reader_${u}"
is_allowed="is_allowed_${u}"
local_dir="${CLICKHOUSE_TMP}/${u}"

cleanup()
{
    rm -rf "${local_dir:?}"
    # A definer cannot be dropped while an object uses it, so the objects are dropped first, with SYNC.
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.dict_definer SYNC;
        DROP DICTIONARY IF EXISTS ${db}.dict_none SYNC;
        DROP DICTIONARY IF EXISTS ${db}.dict_missing SYNC;
        DROP TABLE IF EXISTS ${db}.refreshable_mv, ${db}.mv, ${db}.v_definer, ${db}.v_definer_db, ${db}.v_definer_setting,
            ${db}.v_none, ${db}.v_invoker, ${db}.v_join, ${db}.v_function, ${db}.v_parameterized, ${db}.names_parameterized,
            ${db}.v_plain, ${db}.v_pr, ${db}.v_pr_in, ${db}.v_pr_bare, ${db}.v_pr_loop, ${db}.v_missing, ${db}.refreshable_missing SYNC;
        DROP ROW POLICY IF EXISTS policy_${u} ON ${db}.plain;
        DROP TABLE IF EXISTS ${db}.data, ${db}.names_join, ${db}.names_allowed, ${db}.src, ${db}.dst, ${db}.plain, ${db}.pr SYNC;
        DROP FUNCTION IF EXISTS ${is_allowed};
        DROP DATABASE IF EXISTS ${rdb} SYNC;
        DROP USER IF EXISTS ${definer}, ${definer_db}, ${definer_setting}, ${definer_mv}, ${definer_pr}, ${definer_missing}, ${reader};
    "
}

trap cleanup EXIT
cleanup

server_db=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.server_settings WHERE name = 'default_database'")

# Prints a placeholder for the name of a database.
name_of()
{
    echo "transform($1, ['${db}', '${rdb}', '${server_db}', ''], ['db', 'rdb', 'server default', 'empty'], $1)"
}

${CLICKHOUSE_CLIENT} --query "
    CREATE DATABASE ${rdb};
    CREATE USER ${definer};
    CREATE USER ${definer_db} DEFAULT DATABASE ${db};
    CREATE USER ${definer_setting} SETTINGS database = '${db}';
    CREATE USER ${definer_mv};
    CREATE USER ${definer_pr} DEFAULT DATABASE ${db} SETTINGS sql_security_view_isolation = 'transparent', parallel_replicas_allow_in_with_subquery = 0;
    CREATE USER ${reader};
    GRANT SHOW DATABASES ON ${rdb}.* TO ${reader};
"

echo "--- the database of the body: the user chooses rdb in the query, then with USE"
${CLICKHOUSE_CLIENT} --query "
    CREATE VIEW ${db}.v_definer DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT currentDatabase() AS d, getSetting('database') AS s;
    CREATE VIEW ${db}.v_definer_db DEFINER = ${definer_db} SQL SECURITY DEFINER AS SELECT currentDatabase() AS d, getSetting('database') AS s;
    CREATE VIEW ${db}.v_definer_setting DEFINER = ${definer_setting} SQL SECURITY DEFINER AS SELECT currentDatabase() AS d, getSetting('database') AS s;
    CREATE VIEW ${db}.v_none SQL SECURITY NONE AS SELECT currentDatabase() AS d, getSetting('database') AS s;
    CREATE VIEW ${db}.v_invoker SQL SECURITY INVOKER AS SELECT currentDatabase() AS d, getSetting('database') AS s;
    GRANT SELECT ON ${db}.v_definer TO ${reader};
    GRANT SELECT ON ${db}.v_definer_db TO ${reader};
    GRANT SELECT ON ${db}.v_definer_setting TO ${reader};
    GRANT SELECT ON ${db}.v_none TO ${reader};
    GRANT SELECT ON ${db}.v_invoker TO ${reader};
"
for view in v_definer v_definer_db v_definer_setting v_none v_invoker
do
    ${CLICKHOUSE_CLIENT} --user "${reader}" --query "
        SELECT '${view}', $(name_of d), $(name_of s) FROM ${db}.${view} SETTINGS database = '${rdb}';
        USE ${rdb};
        SELECT '${view}', $(name_of d), $(name_of s) FROM ${db}.${view}"
done

echo "--- names that the view stores without a database"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.data (tenant UInt8, value String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO ${db}.data VALUES (1, 'row of db'), (2, 'row of rdb');

    CREATE TABLE ${db}.names_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
    CREATE TABLE ${rdb}.names_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
    INSERT INTO ${db}.names_join VALUES (1, 1), (2, 0);
    INSERT INTO ${rdb}.names_join VALUES (1, 0), (2, 1);

    CREATE TABLE ${db}.names_allowed (tenant UInt8) ENGINE = MergeTree ORDER BY tenant;
    CREATE TABLE ${rdb}.names_allowed (tenant UInt8) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO ${db}.names_allowed VALUES (1);
    INSERT INTO ${rdb}.names_allowed VALUES (2);
    CREATE FUNCTION ${is_allowed} AS (x) -> x IN (SELECT tenant FROM names_allowed);

    CREATE VIEW ${db}.names_parameterized AS SELECT value FROM ${db}.data WHERE tenant = {t:UInt8};
    CREATE VIEW ${rdb}.names_parameterized AS SELECT value FROM ${db}.data WHERE tenant = {t:UInt8} + 1;

    CREATE VIEW ${db}.v_join DEFINER = ${definer} SQL SECURITY DEFINER
        AS SELECT value FROM ${db}.data WHERE joinGet('names_join', 'ok', tenant) = 1;
    CREATE VIEW ${db}.v_function DEFINER = ${definer} SQL SECURITY DEFINER
        AS SELECT value FROM ${db}.data WHERE ${is_allowed}(tenant);
    CREATE VIEW ${db}.v_parameterized DEFINER = ${definer} SQL SECURITY DEFINER
        AS SELECT value FROM names_parameterized(t = 1);

    GRANT SELECT ON ${db}.* TO ${definer};
    GRANT SELECT ON ${rdb}.* TO ${definer};
    GRANT SHOW TABLES ON ${server_db}.* TO ${definer};
    GRANT SELECT ON ${db}.v_join TO ${reader};
    GRANT SELECT ON ${db}.v_function TO ${reader};
    GRANT SELECT ON ${db}.v_parameterized TO ${reader};
"
read_from()
{
    ${CLICKHOUSE_CLIENT} --user "${reader}" --query "USE $1; SELECT value FROM ${db}.$2" 2>&1 | grep -o -m1 -E "row of r?db|UNKNOWN_TABLE|UNKNOWN_FUNCTION"
}
for view in v_join v_function v_parameterized
do
    echo "${view}, from rdb: $(read_from "${rdb}" "${view}")"
done
${CLICKHOUSE_CLIENT} --query "ALTER USER ${definer} DEFAULT DATABASE ${db}"
for view in v_join v_function v_parameterized
do
    echo "${view}, the definer has a default database, from rdb: $(read_from "${rdb}" "${view}"), from db: $(read_from "${db}" "${view}")"
done

echo "--- materialized views: a refresh runs in the database of the view"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.src (origin String, refresh_db String) ENGINE = MergeTree ORDER BY origin;
    CREATE TABLE ${db}.dst (origin String, refresh_db String, insert_db String) ENGINE = MergeTree ORDER BY origin;
    GRANT SELECT, INSERT ON ${db}.src TO ${definer_mv};
    GRANT SELECT, INSERT ON ${db}.dst TO ${definer_mv};
    GRANT INSERT ON ${db}.src TO ${reader};
    CREATE MATERIALIZED VIEW ${db}.mv TO ${db}.dst DEFINER = ${definer_mv} SQL SECURITY DEFINER
        AS SELECT origin, refresh_db, currentDatabase() AS insert_db FROM ${db}.src;
    CREATE MATERIALIZED VIEW ${db}.refreshable_mv REFRESH EVERY 1 YEAR APPEND TO ${db}.src DEFINER = ${definer_mv} SQL SECURITY DEFINER
        AS SELECT 'refresh' AS origin, currentDatabase() AS refresh_db;
    SYSTEM WAIT VIEW ${db}.refreshable_mv;
"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "USE ${rdb}; INSERT INTO ${db}.src SELECT 'insert', ''"
${CLICKHOUSE_CLIENT} --query "SELECT DISTINCT origin, $(name_of refresh_db), $(name_of insert_db) FROM ${db}.dst ORDER BY origin"

echo "--- a dictionary keeps the database of its own SETTINGS"
definition="(k UInt64, d String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS k, currentDatabase() AS d')) LAYOUT(DIRECT()) SETTINGS(database = '${rdb}')"
${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.dict_definer ${definition} DEFINER = ${definer_db} SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.dict_none ${definition} SQL SECURITY NONE;
    WITH dictGet('${db}.dict_definer', 'd', toUInt64(1)) AS d SELECT 'dict_definer', $(name_of d);
    WITH dictGet('${db}.dict_none', 'd', toUInt64(1)) AS d SELECT 'dict_none', $(name_of d);
"

echo "--- the database setting of the definer names a missing database: only names without a database need it"
${CLICKHOUSE_CLIENT} --query "
    CREATE USER ${definer_missing} SETTINGS database = 'missing_${u}';
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.* TO ${definer_missing};
    GRANT TABLE ENGINE ON MergeTree TO ${definer_missing};
    CREATE DICTIONARY ${db}.dict_missing ${definition} DEFINER = ${definer_missing} SQL SECURITY DEFINER;
    CREATE MATERIALIZED VIEW ${db}.refreshable_missing REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY d
        DEFINER = ${definer_missing} SQL SECURITY DEFINER AS SELECT currentDatabase() AS d;
    CREATE VIEW ${db}.v_missing DEFINER = ${definer_missing} SQL SECURITY DEFINER AS SELECT value FROM ${db}.data;
    SYSTEM WAIT VIEW ${db}.refreshable_missing;
    WITH dictGet('${db}.dict_missing', 'd', toUInt64(1)) AS d SELECT 'dict_missing', $(name_of d);
    SELECT 'refreshable_missing', $(name_of d) FROM ${db}.refreshable_missing;
    SELECT 'v_missing', count() FROM ${db}.v_missing;
"

echo "--- a view that hides rows stays sealed: rdb has a table of the same name without a row policy"
# A view created over a temporary table stores its name without a database.
${CLICKHOUSE_CLIENT} --query "
    CREATE TEMPORARY TABLE plain (id UInt64);
    CREATE VIEW ${db}.v_plain DEFINER = ${definer_db} SQL SECURITY DEFINER AS SELECT id FROM plain;
    CREATE TABLE ${db}.plain (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${rdb}.plain (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE ROW POLICY policy_${u} ON ${db}.plain USING id = 1 TO ${definer_db};
    GRANT SELECT ON ${db}.plain TO ${definer_db};
"
${CLICKHOUSE_CLIENT} --query "
    USE ${rdb};
    SELECT countIf(explain LIKE '%ReadFromSealedView%') FROM (EXPLAIN SELECT id FROM ${db}.v_plain WHERE id = 1)"

echo "--- parallel replicas over the view: a table with a database is found from rdb"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.pr (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE VIEW ${db}.v_pr DEFINER = ${definer_db} SQL SECURITY DEFINER AS SELECT id FROM ${db}.pr;
    INSERT INTO ${db}.pr VALUES (1), (2), (3);
    GRANT SELECT ON ${db}.pr TO ${definer_db};
"
parallel_replicas="enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'parallel_replicas',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_allow_view_over_mergetree = 1,
    parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0, parallel_replicas_min_number_of_rows_per_replica = 0"
# The initiator sends the view to the replicas only if it finds the MergeTree table that the view reads.
${CLICKHOUSE_CLIENT} --query "
    USE ${rdb};
    SET ${parallel_replicas}, parallel_replicas_local_plan = 1;
    SELECT count() > 0 FROM (EXPLAIN SELECT id FROM ${db}.v_pr)
        WHERE explain LIKE '%ReadFromRemoteParallelReplicas%' AND explain LIKE '%v_pr%';
    SELECT id FROM ${db}.v_pr ORDER BY id"

echo "--- parallel replicas over the view: the reader has no grant on its table, every row is returned once"
${CLICKHOUSE_CLIENT} --query "
    GRANT SELECT ON ${db}.pr TO ${definer_pr};
    CREATE VIEW ${db}.v_pr_in DEFINER = ${definer_pr} SQL SECURITY DEFINER
        AS SELECT id FROM ${db}.pr WHERE id IN (SELECT id FROM ${db}.pr);
    GRANT SELECT ON ${db}.v_pr_in TO ${reader};
"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "
    SET ${parallel_replicas}, parallel_replicas_local_plan = 0;
    SELECT count(), sum(id) FROM ${db}.v_pr_in"

echo "--- parallel replicas over the view: a table without a database, every row is returned once"
${CLICKHOUSE_CLIENT} --query "
    CREATE TEMPORARY TABLE pr (id UInt64);
    CREATE VIEW ${db}.v_pr_bare DEFINER = ${definer_pr} SQL SECURITY DEFINER AS SELECT id FROM pr WHERE id IN (SELECT id FROM pr);
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${definer_pr};
    CREATE VIEW ${db}.v_pr_loop DEFINER = ${definer_pr} SQL SECURITY DEFINER AS SELECT id FROM loop(pr) LIMIT 3;
    CREATE TABLE ${rdb}.pr (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO ${rdb}.pr VALUES (10);
"
temporary_table="CREATE TEMPORARY TABLE pr (id UInt64) ENGINE = MergeTree ORDER BY id; INSERT INTO pr VALUES (20);"
for database in "${rdb}" "${db}"
do
    # The view does not see the temporary table of the reader either.
    for prepare in "" "${temporary_table}"
    do
        ${CLICKHOUSE_CLIENT} --query "
            USE ${database};
            ${prepare}
            SET ${parallel_replicas}, parallel_replicas_local_plan = 0;
            SELECT count(), sum(id) FROM ${db}.v_pr_bare"
    done
done
# The table function looks the database up by its name.
${CLICKHOUSE_CLIENT} --query "
    USE ${rdb};
    SET ${parallel_replicas};
    SELECT 'loop', countIf(id <= 3) FROM ${db}.v_pr_loop"

echo "--- a NONE view does not run in the database of the system profile"
mkdir -p "${local_dir}"
cat > "${local_dir}/users.xml" <<EOF
<clickhouse>
    <profiles>
        <default></default>
        <system><database>system</database></system>
    </profiles>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
    <quotas>
        <default></default>
    </quotas>
</clickhouse>
EOF
cat > "${local_dir}/config.xml" <<EOF
<clickhouse>
    <users_config>users.xml</users_config>
    <system_profile>system</system_profile>
</clickhouse>
EOF
${CLICKHOUSE_LOCAL} --config-file "${local_dir}/config.xml" --query "
    CREATE VIEW default.v_none SQL SECURITY NONE AS SELECT currentDatabase() AS d;
    SELECT currentDatabase(), d FROM default.v_none"
