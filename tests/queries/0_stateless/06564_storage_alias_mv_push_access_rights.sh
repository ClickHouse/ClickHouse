#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rows pushed to a materialized view over an Alias stand in for a read through it, so the view's
# definer needs SELECT on every table of the alias's chain, as for a read, and the target's row policies apply.
db_src="${CLICKHOUSE_DATABASE}_src"
db_al="${CLICKHOUSE_DATABASE}_al"
db_mine="${CLICKHOUSE_DATABASE}_mine"
definer="u_def_${CLICKHOUSE_TEST_UNIQUE_NAME}"
policy_alias="p_alias_${CLICKHOUSE_TEST_UNIQUE_NAME}"
policy_plain="p_plain_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m --query "
        DROP DATABASE IF EXISTS ${db_mine} SYNC;
        DROP DATABASE IF EXISTS ${db_al} SYNC;
        DROP DATABASE IF EXISTS ${db_src} SYNC;
        DROP ROW POLICY IF EXISTS ${policy_alias} ON ${db_src}.r;
        DROP ROW POLICY IF EXISTS ${policy_plain} ON ${db_src}.rp;
        DROP USER IF EXISTS ${definer};
    "
}
cleanup
trap cleanup EXIT

function insert()
{
    ${CLICKHOUSE_CLIENT} --async_insert 0 --materialized_views_ignore_errors 0 --query "INSERT INTO $1 (id, secret) VALUES $2" 2>&1 | grep -o -m1 "ACCESS_DENIED"
}

function as_definer()
{
    ${CLICKHOUSE_CLIENT} --user "${definer}" --query "$1" 2>&1 | grep -o -m1 "ACCESS_DENIED"
}

function canaries()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT countIf(secret LIKE '%canary%') FROM ${db_mine}.$1"
}

${CLICKHOUSE_CLIENT} -m --query "
    CREATE DATABASE ${db_src} ENGINE = Atomic;
    CREATE DATABASE ${db_al} ENGINE = Atomic;
    CREATE DATABASE ${db_mine} ENGINE = Atomic;
    CREATE TABLE ${db_src}.t (flag UInt8, id UInt32, secret String, y UInt32 ALIAS id + 1) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${db_src}.p (flag UInt8, id UInt32, secret String, y UInt32 ALIAS id + 1) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${db_al}.t ENGINE = Alias('${db_src}', 't');
    CREATE TABLE ${db_al}.outer ENGINE = Alias('inner');
    CREATE TABLE ${db_al}.inner ENGINE = Alias('${db_src}', 't');
    CREATE USER ${definer} NOT IDENTIFIED;
    GRANT SELECT ON ${db_al}.* TO ${definer};
    GRANT SELECT ON ${db_src}.t TO ${definer};
    GRANT SELECT ON ${db_src}.p TO ${definer};
    GRANT CREATE TABLE, CREATE VIEW, SELECT, INSERT, DROP TABLE ON ${db_mine}.* TO ${definer};
    GRANT TABLE ENGINE ON MergeTree TO ${definer};
"

# Prints the statements creating the materialized views given as pairs of a name and a query.
function view_ddl()
{
    while [ $# -gt 0 ]; do
        echo "CREATE MATERIALIZED VIEW ${db_mine}.$1 ENGINE = MergeTree ORDER BY tuple() DEFINER = CURRENT_USER SQL SECURITY DEFINER AS $2;"
        shift 2
    done
}

function create_views()
{
    ${CLICKHOUSE_CLIENT} --user "${definer}" -m --query "$(view_ddl "$@")"
}

create_views mv_all "SELECT id, secret FROM ${db_al}.t" mv_plain "SELECT id, secret FROM ${db_src}.p" mv_y "SELECT y FROM ${db_al}.t"
echo "Test MV over alias with target grant"
insert "${db_al}.t" "(1, 'before')"
${CLICKHOUSE_CLIENT} --query "SELECT secret FROM ${db_mine}.mv_all"

${CLICKHOUSE_CLIENT} --query "REVOKE SELECT(flag, secret, y) ON ${db_src}.t FROM ${definer}"
echo "Test definer reads revoked column through alias"
as_definer "SELECT secret FROM ${db_al}.t"
echo "Test push to MV over alias after revoke"
insert "${db_al}.t" "(2, 'canary_push')"
canaries mv_all
echo "Test push to MV over alias after revoke with materialized_views_ignore_errors"
${CLICKHOUSE_CLIENT} --async_insert 0 --materialized_views_ignore_errors 1 --query "INSERT INTO ${db_al}.t (id, secret) VALUES (3, 'canary_ignored')" > /dev/null 2>&1 && echo "OK"
${CLICKHOUSE_CLIENT} -m --query "
    SELECT countIf(secret LIKE '%canary%') FROM ${db_mine}.mv_all;
    SELECT countIf(secret = 'canary_ignored') FROM ${db_src}.t;
"

${CLICKHOUSE_CLIENT} -m --query "
    DROP TABLE ${db_mine}.mv_all SYNC;
    REVOKE SELECT(secret) ON ${db_src}.p FROM ${definer};
"
echo "Test push to MV over plain table after revoke"
insert "${db_src}.p" "(2, 'canary_plain')"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${db_mine}.mv_plain SYNC"

create_views mv_id "SELECT id FROM ${db_al}.t" mv_cnt "SELECT count() AS c FROM ${db_al}.t"
${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW ${db_mine}.mv_none ENGINE = MergeTree ORDER BY tuple()
    SQL SECURITY NONE AS SELECT id, secret FROM ${db_al}.t"
echo "Test push of granted columns, count() and an ALIAS column after revoke"
insert "${db_al}.t" "(10, 'after'), (11, 'after')"
${CLICKHOUSE_CLIENT} -m --query "
    SELECT groupArray(id) FROM (SELECT id FROM ${db_mine}.mv_id ORDER BY id);
    SELECT sum(c) FROM ${db_mine}.mv_cnt;
    SELECT countIf(y IN (11, 12)) FROM ${db_mine}.mv_y;
    SELECT countIf(secret = 'after') FROM ${db_mine}.mv_none;
    DROP TABLE ${db_mine}.mv_id SYNC;
    DROP TABLE ${db_mine}.mv_cnt SYNC;
    DROP TABLE ${db_mine}.mv_y SYNC;
    DROP TABLE ${db_mine}.mv_none SYNC;
    GRANT SELECT ON ${db_src}.t TO ${definer};
"

create_views mv_chain "SELECT id, secret FROM ${db_al}.outer"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT ON ${db_al}.inner FROM ${definer}"
echo "Test push to MV over a chain of aliases without grant on the middle one"
insert "${db_al}.outer" "(4, 'canary_chain')"
canaries mv_chain
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${db_mine}.mv_chain SYNC"

${CLICKHOUSE_CLIENT} -m --query "
    CREATE TABLE ${db_src}.r (id UInt32, secret String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${db_src}.rp (id UInt32, secret String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${db_al}.r ENGINE = Alias('${db_src}', 'r');
    GRANT SELECT ON ${db_src}.r TO ${definer};
    GRANT SELECT ON ${db_src}.rp TO ${definer};
    CREATE ROW POLICY ${policy_alias} ON ${db_src}.r FOR SELECT USING id != 5 TO ${definer};
    CREATE ROW POLICY ${policy_plain} ON ${db_src}.rp FOR SELECT USING id != 5 TO ${definer};
"
create_views mv_rp_alias "SELECT id FROM ${db_al}.r" mv_rp_plain "SELECT id FROM ${db_src}.rp"
echo "Test row policies of the target apply to the push"
insert "${db_al}.r" "(5, 'x'), (6, 'y')"
insert "${db_src}.rp" "(5, 'x'), (6, 'y')"
${CLICKHOUSE_CLIENT} -m --query "
    SELECT groupArray(id) FROM (SELECT id FROM ${db_mine}.mv_rp_alias ORDER BY id);
    SELECT groupArray(id) FROM (SELECT id FROM ${db_mine}.mv_rp_plain ORDER BY id);
"

${CLICKHOUSE_CLIENT} --user "${definer}" -m --query "
    $(view_ddl mv_r "SELECT id, secret FROM ${db_al}.t")
    CREATE MATERIALIZED VIEW ${db_mine}.rmv_read REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY
    DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id, secret FROM ${db_al}.t;
"
${CLICKHOUSE_CLIENT} -m --query "
    CREATE MATERIALIZED VIEW ${db_mine}.rmv_append REFRESH EVERY 1 YEAR APPEND TO ${db_al}.t EMPTY
    AS SELECT 0 AS flag, 7 AS id, 'canary_refresh' AS secret;
    REVOKE SELECT(secret) ON ${db_src}.t FROM ${definer};
"
echo "Test refreshable MV appending to the alias"
${CLICKHOUSE_CLIENT} -m --query "SYSTEM REFRESH VIEW ${db_mine}.rmv_append; SYSTEM WAIT VIEW ${db_mine}.rmv_append;" 2>&1 | grep -o -m1 "ACCESS_DENIED"
canaries mv_r
echo "Test refreshable MV reading the alias"
${CLICKHOUSE_CLIENT} -m --query "SYSTEM REFRESH VIEW ${db_mine}.rmv_read; SYSTEM WAIT VIEW ${db_mine}.rmv_read;" 2>&1 | grep -o -m1 "ACCESS_DENIED"

${CLICKHOUSE_CLIENT} -m --query "
    DROP TABLE ${db_mine}.mv_r SYNC;
    REVOKE SELECT ON ${db_src}.t FROM ${definer};
    GRANT SELECT(y) ON ${db_src}.t TO ${definer};
"
create_views mv_cnt_y "SELECT count() AS c FROM ${db_al}.t"
echo "Test push to count() MV over alias with a grant on only an ALIAS column of the target"
insert "${db_al}.t" "(8, 'z')"
${CLICKHOUSE_CLIENT} --query "SELECT sum(c) FROM ${db_mine}.mv_cnt_y"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT ON ${db_src}.t FROM ${definer}"
echo "Test push to count() MV over alias without a grant on the target"
insert "${db_al}.t" "(9, 'z')"
${CLICKHOUSE_CLIENT} --query "SELECT sum(c) FROM ${db_mine}.mv_cnt_y"

${CLICKHOUSE_CLIENT} -m --query "
    DROP TABLE ${db_mine}.mv_cnt_y SYNC;
    GRANT SELECT ON ${db_src}.t TO ${definer};
"
filter_secret="additional_table_filters = {'${db_al}.t': 'secret = \'canary_filter\''}"
create_views \
    mv_filter "SELECT id FROM ${db_al}.t SETTINGS ${filter_secret}" \
    mv_filter_cnt "SELECT count() AS c FROM ${db_al}.t SETTINGS ${filter_secret}" \
    mv_filter_id "SELECT id FROM ${db_al}.t SETTINGS additional_table_filters = {'${db_al}.t': 'id = 21'}"
${CLICKHOUSE_CLIENT} --query "REVOKE SELECT(secret) ON ${db_src}.t FROM ${definer}"
echo "Test push to MV over alias that filters by a revoked column"
insert "${db_al}.t" "(20, 'canary_filter')"
${CLICKHOUSE_CLIENT} --async_insert 0 --materialized_views_ignore_errors 1 --query "INSERT INTO ${db_al}.t (id, secret) VALUES (21, 'canary_filter'), (22, 'other')" > /dev/null 2>&1
${CLICKHOUSE_CLIENT} -m --query "
    SELECT count() FROM ${db_mine}.mv_filter;
    SELECT sum(c) FROM ${db_mine}.mv_filter_cnt;
"
echo "Test push to MV over alias that filters by a granted column"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(id) FROM ${db_mine}.mv_filter_id"
