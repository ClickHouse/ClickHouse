#!/usr/bin/env bash
# Tags: shard, no-fasttest
# A table name without a database in a row policy filter refers to the database of the table the policy is for, not to
# the current database of the reader, whichever consumer analyzes the filter. The reader's current database has tables
# of the same names, holding other tenants.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

D=${CLICKHOUSE_DATABASE}
O=${D}_other
S=${D}_star
V=${D}_vb
# Users, policies on a whole database and SQL functions are server-global.
U="u_${D}"
RO="ro_${D}"
F="f_${D}"
P="rp_${D}"

FORMS="sub tbl cte udf jg dict pv mrgfn cd vb vbq pvj missing valias sc dsq dsc"

function cleanup()
{
    local policied="${D}.v, ${S}.*, ${S}.allowed"
    local tables="v, v_src"
    for form in ${FORMS}; do
        policied+=", ${D}.protected_${form}"
        tables+=", protected_${form}"
    done
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${P} ON ${policied};
    DROP USER IF EXISTS ${U}, ${RO};
    DROP FUNCTION IF EXISTS ${F};
    DROP DATABASE IF EXISTS ${O};
    DROP DATABASE IF EXISTS ${S};
    DROP DATABASE IF EXISTS ${V};
    DROP DICTIONARY IF EXISTS allowed_dict;
    DROP TABLE IF EXISTS ${tables}, pv, pvj, allowed, allowed_join, allowed_dict_src, tenants;
    "
}
trap cleanup EXIT

SETUP="
SET async_insert = 0;
CREATE TABLE allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed VALUES (1);
CREATE TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_join VALUES (1, 1);
CREATE TABLE allowed_dict_src (tenant UInt64, ok UInt8) ENGINE = Memory;
INSERT INTO allowed_dict_src VALUES (1, 1);
CREATE DICTIONARY allowed_dict (tenant UInt64, ok UInt8) PRIMARY KEY tenant
    SOURCE(CLICKHOUSE(TABLE 'allowed_dict_src' DB '${D}')) LIFETIME(0) LAYOUT(FLAT());
CREATE VIEW pv AS SELECT tenant FROM allowed WHERE tenant = {p:UInt8};
-- CREATE VIEW does not qualify the table name in the string literal of joinGet.
CREATE VIEW pvj AS SELECT joinGet('allowed_join', 'ok', toUInt8({p:UInt8})) AS tenant;
CREATE TABLE tenants (tenant UInt8) ENGINE = Memory;
INSERT INTO tenants VALUES (1), (2), (3), (4);
-- CREATE VIEW does not qualify the name of a temporary table: the query of allowed_vb names a bare allowed.
-- Not in a Replicated database, whose replicas run the CREATE without the temporary table.
CREATE DATABASE ${V} ENGINE = Atomic;
CREATE TEMPORARY TABLE allowed (tenant UInt8);
CREATE VIEW ${V}.allowed_vb SQL SECURITY INVOKER AS SELECT tenant FROM allowed;
DROP TEMPORARY TABLE allowed;

CREATE DATABASE ${O};
CREATE TABLE ${O}.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${O}.allowed VALUES (3), (4);
CREATE TABLE ${O}.allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO ${O}.allowed_join VALUES (3, 1);
CREATE TABLE ${O}.allowed_dict_src (tenant UInt64, ok UInt8) ENGINE = Memory;
INSERT INTO ${O}.allowed_dict_src VALUES (3, 1);
CREATE DICTIONARY ${O}.allowed_dict (tenant UInt64, ok UInt8) PRIMARY KEY tenant
    SOURCE(CLICKHOUSE(TABLE 'allowed_dict_src' DB '${O}')) LIFETIME(0) LAYOUT(FLAT());
CREATE VIEW ${O}.pv AS SELECT tenant FROM ${O}.allowed WHERE tenant > {p:UInt8};
CREATE TABLE ${O}.only_in_other (tenant UInt8) ENGINE = Memory;
INSERT INTO ${O}.only_in_other VALUES (1);

CREATE DATABASE ${S};
CREATE TABLE ${S}.protected (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${S}.protected VALUES (1, 't1'), (2, 't2'), (3, 't3');
CREATE TABLE ${S}.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${S}.allowed VALUES (1);

CREATE FUNCTION ${F} AS (t) -> t IN (SELECT tenant FROM allowed);

CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${O};
CREATE USER ${RO} NOT IDENTIFIED DEFAULT DATABASE ${O} SETTINGS readonly = 1;
GRANT SELECT ON ${D}.* TO ${U}, ${RO};
GRANT SELECT ON ${O}.*, SELECT ON ${S}.*, SELECT ON ${V}.*, dictGet ON ${D}.*, dictGet ON ${O}.*,
    CREATE TEMPORARY TABLE, REMOTE ON *.*, TABLE ENGINE ON Memory TO ${U};
"

for form in ${FORMS}; do
    SETUP+="
    CREATE TABLE protected_${form} (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO protected_${form} VALUES (1, 't1'), (2, 't2'), (3, 't3');"
done
SETUP+="
ALTER TABLE protected_sc ADD PROJECTION p (SELECT tenant, secret ORDER BY secret);
ALTER TABLE protected_sc MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
-- A read through Merge computes an ALIAS column over a virtual column before the policy instead of expanding it there.
ALTER TABLE protected_valias ADD COLUMN ok UInt8 ALIAS if(_table = '', 0, joinGet('allowed_join', 'ok', tenant));
CREATE TABLE v_src (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO v_src VALUES (1, 't1'), (2, 't2'), (3, 't3');
CREATE VIEW v AS SELECT tenant, secret FROM v_src;
"

# Every policy names its tables, dictionary, Join table, views and table functions without a database (the view of ${V}: in its query).
function create_policy()
{
    local on=$1 condition=$2 to=${3:-${U}}
    SETUP+="CREATE ROW POLICY ${P} ON ${on} USING ${condition} TO ${to};"
}
create_policy "${D}.protected_sub" "tenant IN (SELECT tenant FROM allowed)" "${U}, ${RO}"
create_policy "${D}.protected_tbl" "tenant IN allowed"
create_policy "${D}.protected_cte" "tenant IN (WITH a AS (SELECT tenant FROM allowed) SELECT tenant FROM a)"
create_policy "${D}.protected_udf" "${F}(tenant)"
create_policy "${D}.protected_jg" "joinGet('allowed_join', 'ok', tenant) = 1"
create_policy "${D}.protected_dict" "dictGetOrDefault('allowed_dict', 'ok', toUInt64(tenant), 0) = 1"
create_policy "${D}.protected_pv" "tenant IN (SELECT tenant FROM pv(p = 1))"
create_policy "${D}.protected_mrgfn" "tenant IN (SELECT tenant FROM merge('^allowed\$'))"
create_policy "${D}.protected_cd" "if(currentDatabase() = '${D}', tenant = 1, tenant = 3)"
create_policy "${D}.protected_vb" "tenant IN ${V}.allowed_vb"
create_policy "${D}.protected_vbq" "tenant IN (SELECT tenant FROM ${V}.allowed_vb)"
create_policy "${D}.protected_pvj" "tenant IN (SELECT tenant FROM pvj(p = 1))"
create_policy "${D}.protected_missing" "tenant IN (SELECT tenant FROM only_in_other)"
create_policy "${D}.protected_valias" "ok = 1"
create_policy "${D}.protected_sc" "has((SELECT groupArray(tenant) FROM allowed), tenant)"
create_policy "${D}.v" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${S}.*" "tenant IN (SELECT tenant FROM allowed)"
# Only the dictionary name is without a database: the reader's query below repeats the subquery.
DICT_FROM="FROM ${D}.tenants WHERE dictGetOrDefault('allowed_dict', 'ok', toUInt64(tenant), 0) = 1"
create_policy "${D}.protected_dsq" "tenant IN (SELECT tenant ${DICT_FROM})"
create_policy "${D}.protected_dsc" "has((SELECT groupArray(tenant) ${DICT_FROM}), tenant)"
${CLICKHOUSE_CLIENT} --multiquery --query "${SETUP}"

# Readers are not sent the settings of the test runner, so that the readonly one can connect at all.
READER="${CLICKHOUSE_CLIENT_BINARY} --host ${CLICKHOUSE_HOST} --port ${CLICKHOUSE_PORT_TCP} --database ${O}"
READER_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?database=${O}&user=${U}"

function result()
{
    grep -oE '^t[0-9]( t[0-9])?$|^[0-9]+$|UNKNOWN_TABLE|TOO_DEEP_SUBQUERIES|Code: [0-9]+' | xargs
}

# The external table that the reader supplies is named `allowed` and holds the tenant 2.
function native()
{
    local user=$1 query=$2
    echo 2 | ${READER} --user "${user}" --external --file=- --name=allowed --structure='tenant UInt8' --query "${query}" 2>&1 | result
}

# Most queries use HTTP: with a client for each of them the test is too slow for the flaky check under ASan.
function http_external()
{
    echo 2 | ${CLICKHOUSE_CURL} -sS --form-string "query=$1" -F "allowed=@-;" \
        "${READER_URL}&allowed_structure=tenant+UInt8&allowed_format=TSV" 2>&1 | result
}

# Every argument is a statement of one session.
function session()
{
    local url="${READER_URL}&session_id=${D}_${RANDOM}_${RANDOM}"
    while [ $# -gt 0 ]; do
        ${CLICKHOUSE_CURL} -sS --form-string "query=$1" "${url}&close_session=$(($# == 1))" 2>&1
        shift
    done | result
}

echo "-- R1: every form of the policy reads the tables of the protected table's database (t1)"
for form in ${FORMS}; do
    [[ ${form} == missing ]] && continue
    echo -n "R1 ${form}: "; session "SELECT secret FROM ${D}.protected_${form} ORDER BY secret"
done
echo -n "R1 missing in the protected table's database (UNKNOWN_TABLE): "
session "SELECT secret FROM ${D}.protected_missing ORDER BY secret"

echo -n "R2 Native external table: "; native "${U}" "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
echo -n "R3 HTTP external table: "; http_external "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
echo -n "R4 session temporary table: "; session \
    "CREATE TEMPORARY TABLE allowed (tenant UInt8) AS SELECT 2" \
    "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
echo -n "R5 readonly reader: "; native "${RO}" "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
# The `ON ${S}.*` policy applies to `${S}.allowed` too, so reading it in the policy's condition recurses.
echo -n "R6 ON db.* policy reading a table of db (TOO_DEEP_SUBQUERIES): "
session "SELECT secret FROM ${S}.protected ORDER BY secret SETTINGS max_subquery_depth = 10"
# A permissive policy of its own lets the table be read unfiltered.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "CREATE ROW POLICY ${P} ON ${S}.allowed USING 1 TO ${U}"
echo -n "R6 ON db.* policy, the table of db has a permissive policy of its own: "
session "SELECT secret FROM ${S}.protected ORDER BY secret"
for inline in 1 0; do
    echo -n "R7 view, analyzer_inline_views = ${inline}: "
    http_external "SELECT secret FROM ${D}.v ORDER BY secret SETTINGS analyzer_inline_views = ${inline}"
    echo -n "R7 the view is not inlined ($((1 - inline))): "
    session "SELECT count() FROM (EXPLAIN QUERY TREE SELECT secret FROM ${D}.v) WHERE endsWith(explain, 'table_name: ${D}.v') SETTINGS analyzer_inline_views = ${inline}"
done
echo -n "R8 merge: "; session "SELECT secret FROM merge('${D}', '^protected_sub\$') ORDER BY secret"
echo -n "R9 merge, the policy reads an ALIAS column over a virtual column: "
session "SELECT secret FROM merge('${D}', '^protected_valias\$') ORDER BY secret"
# A shard applies its row policies to a query shipped as text, not to a serialized query plan (#112891).
echo -n "R10 remote: "
session "SELECT secret FROM remote('127.0.0.2', ${D}, protected_sub, '${U}') ORDER BY secret SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0"
PR_SETTINGS="enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0"
for plan_based in 0 1; do
    echo -n "R11 parallel replicas, parallel_replicas_plan_based = ${plan_based}: "
    session "SELECT secret FROM ${D}.protected_sub ORDER BY secret SETTINGS ${PR_SETTINGS}, parallel_replicas_plan_based = ${plan_based}, log_comment = 'R11_${D}'"
done
echo -n "R11 reads that used parallel replicas (2): "
for _ in $(seq 1 60); do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SYSTEM FLUSH LOGS query_log"
    used=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "
        SELECT count() FROM system.query_log
        WHERE current_database IN (currentDatabase(), '${O}') AND log_comment = 'R11_${D}' AND type = 'QueryFinish' AND is_initial_query
            AND event_date >= yesterday() AND ProfileEvents['ParallelReplicasUsedCount'] > 0")
    [ "${used}" -ge 2 ] && break
    sleep 0.5
done
echo "${used}"
echo -n "R12 mergeTreeProjection: "; session "SELECT secret FROM mergeTreeProjection('${D}', 'protected_sc', 'p') ORDER BY secret"
# The reader's merge('^allowed$') reads its own database (2 rows), the policy's one reads the protected table's (1 row).
echo -n "R13 the reader calls the policy's table function: "
session "SELECT secret FROM ${D}.protected_mrgfn WHERE (SELECT count() FROM merge('^allowed\$')) = 2 ORDER BY secret"
echo -n "R14 the reader repeats the policy's IN subquery with a table function: "
session "SELECT secret FROM ${D}.protected_mrgfn WHERE tenant NOT IN (SELECT tenant FROM merge('^allowed\$')) ORDER BY secret"
# The reader's `allowed_dict` has the tenant 3, the policy's one the tenant 1.
echo -n "R15 the reader repeats the policy's IN subquery with a dictionary: "
session "SELECT secret FROM ${D}.protected_dsq WHERE tenant NOT IN (SELECT tenant ${DICT_FROM}) ORDER BY secret"
echo -n "R15s the reader repeats the policy's scalar subquery with a dictionary: "
session "SELECT secret FROM ${D}.protected_dsc WHERE NOT has((SELECT groupArray(tenant) ${DICT_FROM}), tenant) ORDER BY secret"

echo "-- N: what the reader's own query and a policy with qualified names read is unchanged"
echo -n "N1 the reader's table (2): "; session "SELECT count() FROM allowed"
echo -n "N2 a JOIN of two tables of two databases (t1 t1): "
session "SELECT p.secret || ' ' || s.secret FROM ${D}.protected_sub AS p JOIN ${S}.protected AS s USING tenant ORDER BY p.secret"
# The policy is for a table of the database _table_function, which is not in the catalog.
# In clickhouse-local: on the server the policy would make the reads of numbers() of other users fail.
echo -n "N3 a policy on a table function reads a DEFINER view (1): "
${CLICKHOUSE_LOCAL} --multiquery --query "
CREATE TABLE allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed VALUES (1);
CREATE VIEW allowed_vd SQL SECURITY DEFINER AS SELECT tenant FROM allowed;
CREATE ROW POLICY ${P} ON _table_function.numbers USING number IN (SELECT tenant FROM default.allowed_vd) TO ALL;
SELECT number FROM numbers(4);
" 2>&1 | result
