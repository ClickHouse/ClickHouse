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
A=${D}_a
V=${D}_vb
# Users, policies on a whole database and SQL functions are server-global.
U="u_${D}"
RO="ro_${D}"
F="f_${D}"
P="rp_${D}"

FORMS="sub tbl cte udf jg dict pv pvj mrgfn cd missing vb vbq"

function cleanup()
{
    local tables="${D}.v, ${D}.protected_sc, ${D}.protected_dsq, ${D}.protected_dsc, ${D}.tgt, ${A}.al, ${D}.tgtj, ${A}.alj, ${D}.tgts, ${A}.als, ${D}.tgtm, ${A}.alm, ${D}.tgtv, ${A}.alv, ${D}.tgtw, ${A}.alw, ${D}.tgtb, ${A}.alb, ${D}.ms, ${A}.ms, ${S}.*, ${S}.allowed"
    for form in ${FORMS}; do
        tables+=", ${D}.protected_${form}"
    done
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${P} ON ${tables};
    DROP USER IF EXISTS ${U}, ${RO};
    DROP FUNCTION IF EXISTS ${F};
    DROP DATABASE IF EXISTS ${A};
    DROP DATABASE IF EXISTS ${O};
    DROP DATABASE IF EXISTS ${S};
    DROP DATABASE IF EXISTS ${V};
    "
}
trap cleanup EXIT
cleanup

SETUP="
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
CREATE TABLE allowed_t (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed_t VALUES (1), (3);
CREATE TABLE allowed_jm (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_jm VALUES (1, 1), (3, 1);
CREATE TABLE tenants (tenant UInt8) ENGINE = Memory;
INSERT INTO tenants VALUES (1), (2), (3), (4);
-- CREATE VIEW does not qualify the name of a temporary table: these views name \`allowed\` and \`allowed_t\` without a database.
-- Not in a Replicated database, whose replicas run the CREATE without the temporary table.
CREATE DATABASE ${V} ENGINE = Atomic;
CREATE TEMPORARY TABLE allowed (tenant UInt8);
CREATE VIEW ${V}.allowed_vb SQL SECURITY INVOKER AS SELECT tenant FROM allowed;
DROP TEMPORARY TABLE allowed;
CREATE TEMPORARY TABLE allowed_t (tenant UInt8);
CREATE VIEW ${V}.allowed_tvb SQL SECURITY INVOKER AS SELECT tenant FROM allowed_t;
DROP TEMPORARY TABLE allowed_t;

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
CREATE TABLE ${O}.allowed_t (tenant UInt8) ENGINE = Memory;
INSERT INTO ${O}.allowed_t VALUES (3);

CREATE DATABASE ${S};
CREATE TABLE ${S}.protected (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${S}.protected VALUES (1, 't1'), (2, 't2'), (3, 't3');
CREATE TABLE ${S}.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${S}.allowed VALUES (1);

CREATE DATABASE ${A};
CREATE TABLE ${A}.allowed_t (tenant UInt8) ENGINE = Memory;
INSERT INTO ${A}.allowed_t VALUES (1), (2);
CREATE TABLE ${A}.allowed_jm (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO ${A}.allowed_jm VALUES (1, 1), (2, 1);

CREATE FUNCTION ${F} AS (t) -> t IN (SELECT tenant FROM allowed);
"
for form in ${FORMS} sc src dsq dsc tgt tgtj tgts tgtm tgtv tgtw tgtb ms; do
    table="protected_${form}"
    [[ ${form} == tgt* || ${form} == ms ]] && table=${form}
    SETUP+="
CREATE TABLE ${table} (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${table} VALUES (1, 't1'), (2, 't2'), (3, 't3');"
done
for form in "" j s m v w b; do
    SETUP+="
CREATE TABLE ${A}.al${form} ENGINE = Alias(${D}, tgt${form});"
done
SETUP+="
ALTER TABLE protected_sc ADD PROJECTION p (SELECT tenant, secret ORDER BY secret);
ALTER TABLE protected_sc MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
CREATE VIEW v AS SELECT tenant, secret FROM protected_src;
CREATE TABLE mrg ENGINE = Merge('${A}', '^al\$');
CREATE TABLE ${A}.ms (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${A}.ms VALUES (1, 't1'), (2, 't2'), (3, 't3');

CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${O};
CREATE USER ${RO} NOT IDENTIFIED DEFAULT DATABASE ${O} SETTINGS readonly = 1;
GRANT SELECT ON ${D}.*, SELECT ON ${O}.*, SELECT ON ${S}.*, SELECT ON ${A}.*, SELECT ON ${V}.*, dictGet ON ${D}.*, dictGet ON ${O}.* TO ${U}, ${RO};
GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U};
GRANT TABLE ENGINE ON Memory TO ${U};
"
${CLICKHOUSE_CLIENT} --multiquery --query "${SETUP}"

# Every policy names its tables, dictionary, Join table, views and table functions without a database (the views of ${V}: in their queries).
POLICIES=""
function create_policy()
{
    local on=$1 condition=$2
    POLICIES+="CREATE ROW POLICY ${P} ON ${on} USING ${condition} TO ${U}, ${RO};"
}
create_policy "${D}.protected_sub" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${D}.protected_tbl" "tenant IN allowed"
create_policy "${D}.protected_cte" "tenant IN (WITH a AS (SELECT tenant FROM allowed) SELECT tenant FROM a)"
create_policy "${D}.protected_udf" "${F}(tenant)"
create_policy "${D}.protected_jg" "joinGet('allowed_join', 'ok', tenant) = 1"
create_policy "${D}.protected_dict" "dictGetOrDefault('allowed_dict', 'ok', toUInt64(tenant), 0) = 1"
create_policy "${D}.protected_pv" "tenant IN (SELECT tenant FROM pv(p = 1))"
create_policy "${D}.protected_pvj" "tenant IN (SELECT tenant FROM pvj(p = 1))"
create_policy "${D}.protected_mrgfn" "tenant IN (SELECT tenant FROM merge('^allowed\$'))"
create_policy "${D}.protected_cd" "if(currentDatabase() = '${D}', tenant = 1, tenant = 3)"
create_policy "${D}.protected_missing" "tenant IN (SELECT tenant FROM only_in_other)"
create_policy "${D}.protected_vb" "tenant IN ${V}.allowed_vb"
create_policy "${D}.protected_vbq" "tenant IN (SELECT tenant FROM ${V}.allowed_vb)"
create_policy "${D}.protected_sc" "has((SELECT groupArray(tenant) FROM allowed), tenant)"
create_policy "${D}.v" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${S}.*" "tenant IN (SELECT tenant FROM allowed)"
# Only the dictionary name is without a database: the reader's query below repeats the subquery.
DICT_FROM="FROM ${D}.tenants WHERE dictGetOrDefault('allowed_dict', 'ok', toUInt64(tenant), 0) = 1"
create_policy "${D}.protected_dsq" "tenant IN (SELECT tenant ${DICT_FROM})"
create_policy "${D}.protected_dsc" "has((SELECT groupArray(tenant) ${DICT_FROM}), tenant)"
# An alias and its target in two databases: each policy reads `allowed_t` of its own database ({1, 2} and {1, 3}).
for on in "${D}.tgt" "${A}.al"; do
    create_policy "${on}" "tenant IN (SELECT tenant FROM allowed_t)"
done
for on in "${D}.tgtm" "${A}.alm"; do
    create_policy "${on}" "tenant IN (SELECT tenant FROM merge('^allowed_t\$'))"
done
for on in "${D}.tgtv" "${A}.alv"; do
    create_policy "${on}" "tenant IN (SELECT tenant FROM view(SELECT tenant FROM allowed_t))"
done
for on in "${D}.tgtw" "${A}.alw"; do
    create_policy "${on}" "has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed_t)), tenant)"
done
# One view in both policies: its query reads \`allowed_t\` of the database of each policy.
for on in "${D}.tgtb" "${A}.alb"; do
    create_policy "${on}" "tenant IN ${V}.allowed_tvb"
done
for on in "${D}.ms" "${A}.ms"; do
    create_policy "${on}" "has((SELECT groupArray(tenant) FROM allowed_t), tenant)"
done
# The same text in both policies: a node or a scalar shared by the two would read one database.
for on in "${D}.tgtj" "${A}.alj"; do
    create_policy "${on}" "joinGet('allowed_jm', 'ok', tenant) = 1"
done
for on in "${D}.tgts" "${A}.als"; do
    create_policy "${on}" "has((SELECT groupArray(tenant) FROM allowed_t), tenant)"
done
${CLICKHOUSE_CLIENT} --multiquery --query "${POLICIES}"

# Readers are not sent the settings of the test runner, so that the readonly one can connect at all.
READER="${CLICKHOUSE_CLIENT_BINARY} --host ${CLICKHOUSE_HOST} --port ${CLICKHOUSE_PORT_TCP} --database ${O}"
READER_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?database=${O}"

function filter_output()
{
    grep -oE '^t[0-9]( t[0-9])?$|^R[0-9A-Z]+.*: .*$|^[0-9]+$|UNKNOWN_TABLE|TOO_DEEP_SUBQUERIES|Code: [0-9]+' | xargs
}

# The external table the reader supplies is named `allowed` and holds the tenant 2.
function native()
{
    local user=$1 query=$2
    echo 2 | ${READER} --user "${user}" --external --file=- --name=allowed --structure='tenant UInt8' --query "${query}" 2>&1 | filter_output
}

function reader()
{
    ${READER} --user "${U}" --multiquery --query "$1" 2>&1 | filter_output
}

echo "-- R1: every form of the policy reads the tables of the protected table's database (t1)"
R1=""
for form in ${FORMS}; do
    [[ ${form} == missing || ${form} == pvj ]] && continue
    R1+="SELECT 'R1 ${form}: ' || arrayStringConcat(arraySort(groupUniqArray(secret)), ' ') FROM ${D}.protected_${form};"
done
${READER} --user "${U}" --multiquery --query "${R1}" 2>&1
echo -n "R1 pvj: "; reader "SELECT secret FROM ${D}.protected_pvj ORDER BY secret"
echo -n "R1 missing in the protected table's database (UNKNOWN_TABLE): "
reader "SELECT secret FROM ${D}.protected_missing ORDER BY secret"

echo -n "R2 Native external table: "; native "${U}" "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
echo -n "R3 HTTP external table: "
echo 2 | ${CLICKHOUSE_CURL} -sS -F 'allowed=@-;' \
    "${READER_URL}&user=${U}&allowed_structure=tenant+UInt8&allowed_format=TSV&query=SELECT+secret+FROM+${D}.protected_sub+ORDER+BY+secret" 2>&1 \
    | filter_output
echo -n "R4 session temporary table: "
reader "CREATE TEMPORARY TABLE allowed (tenant UInt8); INSERT INTO allowed VALUES (2); SELECT secret FROM ${D}.protected_sub ORDER BY secret"
echo -n "R5 readonly reader: "; native "${RO}" "SELECT secret FROM ${D}.protected_sub ORDER BY secret"
# The `ON ${S}.*` policy applies to `${S}.allowed` too, so reading it in the policy's condition recurses.
echo -n "R6 ON db.* policy reading a table of db (TOO_DEEP_SUBQUERIES): "
reader "SELECT secret FROM ${S}.protected ORDER BY secret SETTINGS max_subquery_depth = 10"
# A permissive policy of its own lets the table be read unfiltered.
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY ${P} ON ${S}.allowed USING 1 TO ${U}, ${RO}"
echo -n "R6 ON db.* policy, the table of db has a permissive policy of its own: "; reader "SELECT secret FROM ${S}.protected ORDER BY secret"
for inline in 1 0; do
    echo -n "R7 view, analyzer_inline_views = ${inline}: "
    native "${U}" "SELECT secret FROM ${D}.v ORDER BY secret SETTINGS analyzer_inline_views = ${inline}"
done
echo -n "R8 alias and target in two databases: "; reader "SELECT secret FROM ${A}.al ORDER BY secret"
echo -n "R9 Merge over the alias: "; reader "SELECT secret FROM ${D}.mrg ORDER BY secret"
# A shard applies its row policies to a query shipped as text, not to a serialized query plan (#112891).
echo -n "R10 remote: "
reader "SELECT secret FROM remote('127.0.0.2', ${D}, protected_sub, '${U}') ORDER BY secret SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0"
PR_SETTINGS="enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0"
for plan_based in 0 1; do
    echo -n "R11 parallel replicas, parallel_replicas_plan_based = ${plan_based}: "
    reader "SELECT secret FROM ${D}.protected_sub ORDER BY secret SETTINGS ${PR_SETTINGS}, parallel_replicas_plan_based = ${plan_based}"
done
echo -n "R12 mergeTreeProjection: "; reader "SELECT secret FROM mergeTreeProjection('${D}', 'protected_sc', 'p') ORDER BY secret"
# The reader's merge('^allowed$') reads its own database (2 rows), the policy's one reads the protected table's (1 row).
echo -n "R13 the reader calls the policy's table function: "
reader "SELECT secret FROM ${D}.protected_mrgfn WHERE (SELECT count() FROM merge('^allowed\$')) = 2 ORDER BY secret"
echo -n "R14 the reader repeats the policy's IN subquery with a table function: "
reader "SELECT secret FROM ${D}.protected_mrgfn WHERE tenant NOT IN (SELECT tenant FROM merge('^allowed\$')) ORDER BY secret"
# The reader's `allowed_dict` has the tenant 3, the policy's one the tenant 1.
echo -n "R15 the reader repeats the policy's IN subquery with a dictionary: "
reader "SELECT secret FROM ${D}.protected_dsq WHERE tenant NOT IN (SELECT tenant ${DICT_FROM}) ORDER BY secret"
echo -n "R15s the reader repeats the policy's scalar subquery with a dictionary: "
reader "SELECT secret FROM ${D}.protected_dsc WHERE NOT has((SELECT groupArray(tenant) ${DICT_FROM}), tenant) ORDER BY secret"

echo "-- M: two policies with the same text in two databases"
echo -n "M1 joinGet: "; reader "SELECT secret FROM ${A}.alj ORDER BY secret"
echo -n "M1 joinGet, through Merge: "; reader "SELECT secret FROM merge('${A}', '^alj\$') ORDER BY secret"
echo -n "M1 scalar: "; reader "SELECT secret FROM ${A}.als ORDER BY secret"
echo -n "M1 scalar, through Merge: "; reader "SELECT secret FROM merge('${A}', '^als\$') ORDER BY secret"
echo -n "M3 merge(): "; reader "SELECT secret FROM ${A}.alm ORDER BY secret"
echo -n "M3 view(): "; reader "SELECT secret FROM ${A}.alv ORDER BY secret"
echo -n "M3s view(), a scalar: "; reader "SELECT secret FROM ${A}.alw ORDER BY secret"
echo -n "M4 Merge over two tables of two databases, a scalar: "
reader "SELECT 'R' || db || ': ' || arrayStringConcat(arraySort(groupArray(secret)), ' ')
    FROM (SELECT if(_database = '${D}', 'D', 'A') AS db, secret FROM merge(REGEXP('^${D}(_a)?\$'), '^ms\$')) GROUP BY db ORDER BY db"
echo -n "M5 IN one view whose query names a table without a database: "; reader "SELECT secret FROM ${A}.alb ORDER BY secret"

echo "-- N: what the reader's own query reads is unchanged"
echo -n "N1 the reader's table (2): "; reader "SELECT count() FROM allowed"
echo -n "N2 a JOIN of two tables of two databases (t1 t1): "
reader "SELECT p.secret || ' ' || s.secret FROM ${D}.protected_sub AS p JOIN ${S}.protected AS s USING tenant ORDER BY p.secret"
