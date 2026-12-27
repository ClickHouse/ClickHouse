#!/usr/bin/env bash
# Tags: shard, no-fasttest
# A row policy filter that names a table without a database reads the table of the database catalog, never an
# external or temporary table that the reader supplies (Native and HTTP external data, session temporary tables,
# the working table of the reader's recursive CTE), whichever consumer analyzes the filter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB=${CLICKHOUSE_DATABASE}
# Users, policies on a whole database and SQL functions are server-global.
U="u_${DB}"
RO="ro_${DB}"
F="f_${DB}"
POLICY="rp_${DB}"
VB="${DB}_vb.allowed_vb"

FORMS="sub tbl cte udf scalar ifscalar jg jgid alias valias glob tv tr ts mcte pvj pvt mcte2 tvs vb vbq vbs vr vd vn"

function cleanup()
{
    local policied="${DB}.v, ${DB}_star.*"
    local tables="v, protected_src"
    for form in ${FORMS}; do
        policied+=", ${DB}.protected_${form}"
        tables+=", protected_${form}"
    done
    tables+=", pvj, allowed_vr, allowed_vd, allowed_vn, allowed_dist, allowed, allowed_join, allowed_wide, allowed_ts"
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${POLICY} ON ${policied};
    DROP USER IF EXISTS ${U}, ${RO};
    DROP FUNCTION IF EXISTS ${F};
    DROP DATABASE IF EXISTS ${DB}_other;
    DROP DATABASE IF EXISTS ${DB}_star;
    DROP DATABASE IF EXISTS ${DB}_vb;
    DROP TABLE IF EXISTS ${tables};
    "
}
trap cleanup EXIT

SETUP="
SET async_insert = 0;
CREATE TABLE allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed VALUES (1);
CREATE TABLE allowed_dist AS allowed ENGINE = Distributed(test_cluster_two_shards, ${DB}, allowed);
CREATE TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_join VALUES (1, 1);
CREATE TABLE allowed_wide (tenant UInt8, ok UInt16) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_wide VALUES (1, 2), (2, 257), (3, 1);
CREATE VIEW pvj AS SELECT joinGet('allowed_join', 'ok', toUInt8({p:UInt8})) AS tenant;
CREATE TABLE allowed_ts ENGINE = TimeSeries SETTINGS allow_experimental_time_series_table = 1;
-- CREATE VIEW does not qualify the name of a temporary table: the query of allowed_vb names a bare allowed.
-- Not in a Replicated database, whose replicas run the CREATE without the temporary table.
CREATE DATABASE ${DB}_vb ENGINE = Atomic;
CREATE TEMPORARY TABLE allowed (tenant UInt8);
CREATE VIEW ${VB} SQL SECURITY INVOKER AS SELECT tenant FROM allowed;
DROP TEMPORARY TABLE allowed;
-- The recursive member reads a scalar over the working table r.
CREATE VIEW allowed_vr SQL SECURITY INVOKER AS WITH RECURSIVE r AS
(
    SELECT tenant FROM allowed
    UNION ALL
    SELECT toUInt8(tenant + 1) FROM r WHERE tenant < 2 AND has((SELECT groupArray(tenant) FROM r), toUInt8(tenant + 1))
)
SELECT tenant FROM r;
-- The query_cache_ttl of the reader applies to a subquery that these views cache.
CREATE VIEW allowed_vd SQL SECURITY DEFINER AS SELECT tenant FROM (SELECT tenant FROM allowed SETTINGS use_query_cache = 1);
CREATE VIEW allowed_vn SQL SECURITY NONE AS SELECT tenant FROM (SELECT tenant FROM allowed SETTINGS use_query_cache = 1);

CREATE DATABASE ${DB}_other;
CREATE TABLE ${DB}_other.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${DB}_other.allowed VALUES (3);

CREATE DATABASE ${DB}_star;
CREATE TABLE ${DB}_star.protected (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${DB}_star.protected VALUES (1, 't1'), (2, 't2'), (3, 't3');

CREATE FUNCTION ${F} AS (t) -> t IN (SELECT tenant FROM allowed);

-- The servers that a remote read reaches resolve a table name without a database in the default database of the user.
CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${DB};
CREATE USER ${RO} NOT IDENTIFIED DEFAULT DATABASE ${DB} SETTINGS readonly = 1;
GRANT SELECT ON ${DB}.allowed, SELECT ON ${DB}.allowed_dist, SELECT ON ${DB}.allowed_join, SELECT ON ${DB}.allowed_wide, SELECT ON ${DB}.allowed_ts,
    SELECT ON ${DB}.pvj, SELECT ON ${VB}, SELECT ON ${DB}.allowed_vr, SELECT ON ${DB}.allowed_vd, SELECT ON ${DB}.allowed_vn, SELECT ON ${DB}_other.allowed, SELECT ON ${DB}_star.* TO ${U}, ${RO};
GRANT SELECT ON system.query_cache TO ${U};
GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U};
GRANT CREATE ARBITRARY TEMPORARY TABLE ON *.* TO ${U};
GRANT TABLE ENGINE ON Memory, TABLE ENGINE ON Join TO ${U};
"

GRANTS="SELECT ON ${DB}.v"
for form in ${FORMS} src; do
    SETUP+="
    CREATE TABLE protected_${form} (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO protected_${form} VALUES (1, 't1'), (2, 't2'), (3, 't3');"
    GRANTS+=", SELECT ON ${DB}.protected_${form}"
done
SETUP+="
ALTER TABLE protected_scalar ADD PROJECTION p (SELECT tenant, secret ORDER BY secret);
ALTER TABLE protected_scalar MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE protected_alias ADD COLUMN ok UInt8 ALIAS joinGet('allowed_wide', 'ok', tenant);
-- A read through Merge computes an ALIAS column over a virtual column before the policy instead of expanding it there.
ALTER TABLE protected_valias ADD COLUMN ok UInt8 ALIAS if(_table = '', 0, joinGet('allowed_wide', 'ok', tenant));
CREATE VIEW v AS SELECT tenant, secret FROM protected_src;
GRANT ${GRANTS} TO ${U}, ${RO};
"

# Every policy names the table `allowed` (or `allowed_join`, `allowed_ts`) without a database.
function create_policy()
{
    local on=$1 condition=$2
    SETUP+="CREATE ROW POLICY ${POLICY} ON ${on} USING ${condition} TO ${U}, ${RO};"
}
create_policy "${DB}.protected_sub" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${DB}.protected_tbl" "tenant IN allowed"
create_policy "${DB}.protected_cte" "tenant IN (WITH a AS (SELECT tenant FROM allowed) SELECT tenant FROM a)"
create_policy "${DB}.protected_udf" "${F}(tenant)"
create_policy "${DB}.protected_scalar" "has((SELECT groupArray(tenant) FROM allowed), tenant)"
create_policy "${DB}.protected_ifscalar" "if(tenant > 0, has((SELECT groupArray(tenant) FROM allowed), tenant), 0)"
create_policy "${DB}.protected_jg" "joinGet('allowed_join', 'ok', tenant) = 1"
create_policy "${DB}.protected_jgid" "joinGet(allowed_join, 'ok', tenant) = 1"
# The type of `ok` in `allowed_wide` decides whether the value of the column is cast to UInt8: 257 becomes 1.
create_policy "${DB}.protected_alias" "ok != 1"
create_policy "${DB}.protected_valias" "ok != 1"
create_policy "${DB}.protected_glob" "tenant IN (SELECT tenant FROM allowed_dist WHERE tenant GLOBAL IN (SELECT tenant FROM allowed))"
create_policy "${DB}.protected_tv" "tenant IN (SELECT tenant FROM view(SELECT tenant FROM allowed))"
create_policy "${DB}.protected_tr" "tenant IN (SELECT tenant FROM remote('127.0.0.2', view(SELECT tenant FROM allowed), '${U}'))"
create_policy "${DB}.protected_ts" "tenant IN (SELECT count() + 1 FROM timeSeriesTags(allowed_ts))"
create_policy "${DB}.protected_mcte" "tenant IN (WITH m AS MATERIALIZED (SELECT tenant FROM allowed_dist) SELECT tenant FROM m WHERE tenant IN m)"
create_policy "${DB}.protected_pvj" "tenant IN (SELECT tenant FROM pvj(p = 1))"
# Passes every row while the column of `pvj` has the type of the real `allowed_join`.
create_policy "${DB}.protected_pvt" "(SELECT any(toTypeName(tenant)) FROM pvj(p = 1)) = 'UInt8'"
create_policy "${DB}.protected_mcte2" "tenant IN (WITH m AS MATERIALIZED (SELECT tenant FROM allowed) SELECT tenant FROM allowed_dist WHERE tenant IN (SELECT tenant FROM m) AND tenant IN (SELECT tenant FROM m))"
create_policy "${DB}.protected_tvs" "has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed)), tenant)"
create_policy "${DB}.protected_vb" "tenant IN ${VB}"
create_policy "${DB}.protected_vbq" "tenant IN (SELECT tenant FROM ${VB})"
create_policy "${DB}.protected_vbs" "has((SELECT groupArray(tenant) FROM ${VB}), tenant)"
create_policy "${DB}.protected_vr" "tenant IN allowed_vr"
create_policy "${DB}.protected_vd" "tenant IN (SELECT tenant FROM allowed_vd)"
create_policy "${DB}.protected_vn" "tenant IN (SELECT tenant FROM allowed_vn)"
create_policy "${DB}.v" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${DB}_star.*" "tenant IN (SELECT tenant FROM allowed)"
${CLICKHOUSE_CLIENT} --multiquery --query "${SETUP}"

# Readers are not sent the settings of the test runner, so that the readonly one can connect at all.
READER="${CLICKHOUSE_CLIENT_BINARY} --host ${CLICKHOUSE_HOST} --port ${CLICKHOUSE_PORT_TCP} --database ${DB}"
READER_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/"

function result()
{
    grep -oE '^t[0-9]$|^[0-9]+$|UNKNOWN_TABLE|UNEXPECTED_TABLE_ENGINE|ILLEGAL_TYPE_OF_ARGUMENT|Code: [0-9]+' | xargs
}

# A query of a reader that supplies the external table `name` with the rows `data`.
function native()
{
    local user=$1 name=$2 query=$3 data=$4
    echo "${data}" | ${READER} --user "${user}" --external --file=- --name="${name}" --structure='tenant UInt8' --query "${query}" 2>&1 | result
}

# Most queries use HTTP: with a client for each of them the test is too slow for the flaky check under ASan.
function http()
{
    local user=$1 name=$2 query=$3 data=$4 structure=${5:-tenant UInt8} database=${6:-${DB}}
    echo "${data}" | ${CLICKHOUSE_CURL} -sS --form-string "query=${query}" -F "${name}=@-;" \
        "${READER_URL}?database=${database}&user=${user}&${name}_structure=${structure// /+}&${name}_format=TSV" 2>&1 | result
}

# Every argument is a statement of one session.
function session()
{
    local url="${READER_URL}?database=${DB}&user=${U}&session_id=${DB}_${RANDOM}_${RANDOM}"
    while [ $# -gt 0 ]; do
        ${CLICKHOUSE_CURL} -sS --form-string "query=$1" "${url}&close_session=$(($# == 1))" 2>&1
        shift
    done | result
}

echo "-- A: the policy reads the table of the database catalog (t1)"
A1=""
for form in ${FORMS}; do
    A1+="SELECT 'A1 ${form}: ' || arrayStringConcat(arraySort(groupUniqArray(secret)), ' ') FROM protected_${form} SETTINGS enable_materialized_cte = 1;"
done
${READER} --user "${U}" --multiquery --query "${A1}" 2>&1
echo -n "A2 Native: "; native "${U}" allowed "SELECT secret FROM protected_sub ORDER BY secret" 2
echo -n "A3 HTTP: "; http "${U}" allowed "SELECT secret FROM protected_sub ORDER BY secret" 2
echo -n "A4 temporary table: "; session \
    "CREATE TEMPORARY TABLE allowed (tenant UInt8) AS SELECT 2" \
    "SELECT secret FROM protected_sub ORDER BY secret"
# The policy reads `allowed` of the reader's current database, as any table name without a database does;
# the external table of the same name is ignored (t3).
echo -n "A5 other current database: "
http "${U}" allowed "SELECT secret FROM ${DB}.protected_sub ORDER BY secret" 2 'tenant UInt8' "${DB}_other"
echo -n "A6 recursive CTE: "; session "WITH RECURSIVE allowed AS
(
    SELECT toUInt8(2) AS tenant, '' AS secret
    UNION ALL
    SELECT p.tenant, p.secret FROM protected_sub AS p, allowed AS a WHERE a.secret = ''
)
SELECT secret FROM allowed WHERE secret != '' ORDER BY secret"

echo "-- B: every form of the policy ignores the external table (t1)"
for form in tbl cte udf scalar ifscalar; do
    echo -n "B ${form}: "; http "${U}" allowed "SELECT secret FROM protected_${form} ORDER BY secret" 2
done
echo -n "B star: "; http "${U}" allowed "SELECT secret FROM ${DB}_star.protected ORDER BY secret" 2
# A session temporary `Join` table is what a bare `joinGet` name would prefer.
for form in jg jgid; do
    echo -n "B ${form}: "; session \
        "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 2, 1" \
        "SELECT secret FROM protected_${form} ORDER BY secret"
done

echo "-- C: a readonly reader (t1 t1 2)"
echo -n "C Native: "; native "${RO}" allowed "SELECT secret FROM protected_sub ORDER BY secret" 2
echo -n "C HTTP: "; http "${RO}" allowed "SELECT secret FROM protected_sub ORDER BY secret" 2
echo -n "C own external table: "; native "${RO}" allowed "SELECT tenant FROM allowed" 2

echo "-- D: every consumer of the policy ignores the external table (t1)"
echo -n "D1 merge: "; http "${U}" allowed "SELECT secret FROM merge('${DB}', '^protected_sub\$') ORDER BY secret" 2
echo -n "D1b merge joinGet: "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 2, 1" \
    "SELECT secret FROM merge('${DB}', '^protected_jg\$') ORDER BY secret"
# The reader's own read of the column still uses the temporary table (0).
for form in alias valias; do
    echo -n "D1c merge ${form}: "; session \
        "CREATE TEMPORARY TABLE allowed_wide (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant)" \
        "SELECT secret FROM merge('${DB}', '^protected_${form}\$') ORDER BY secret"
    echo -n "D1d merge ${form}, the column in the reader's query: "; session \
        "CREATE TEMPORARY TABLE allowed_wide (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant)" \
        "SELECT arrayJoin([secret, toString(ok)]) FROM merge('${DB}', '^protected_${form}\$') ORDER BY ALL DESC"
done
for inline in 1 0; do
    echo -n "D2 view, analyzer_inline_views = ${inline}: "
    http "${U}" allowed "SELECT secret FROM v ORDER BY secret SETTINGS analyzer_inline_views = ${inline}" 2
done
echo -n "D3 mergeTreeProjection: "; http "${U}" allowed "SELECT secret FROM mergeTreeProjection('${DB}', 'protected_scalar', 'p') ORDER BY secret" 2
# A shard applies its row policies to a query shipped as text, not to a serialized query plan (#112891).
AS_TEXT="serialize_query_plan = 0"
for local in 0 1; do
    echo -n "D4 remote, prefer_localhost_replica = ${local}: "
    http "${U}" allowed "SELECT DISTINCT secret FROM remote('127.0.0.{1,2}', ${DB}, protected_sub, '${U}') ORDER BY secret SETTINGS prefer_localhost_replica = ${local}, ${AS_TEXT}" 2
done
PR_SETTINGS="enable_parallel_replicas = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', automatic_parallel_replicas_mode = 0"
for plan_based in 0 1; do
    echo -n "D5 parallel replicas, parallel_replicas_plan_based = ${plan_based}: "
    http "${U}" allowed "SELECT secret FROM protected_sub ORDER BY secret SETTINGS ${PR_SETTINGS}, parallel_replicas_plan_based = ${plan_based}, log_comment = 'D5'" 2
done
echo -n "D5 reads that used parallel replicas (2): "
for _ in $(seq 1 60); do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SYSTEM FLUSH LOGS query_log"
    used=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND log_comment = 'D5' AND type = 'QueryFinish' AND is_initial_query
            AND event_date >= yesterday() AND ProfileEvents['ParallelReplicasUsedCount'] > 0")
    [ "${used}" -ge 2 ] && break
    sleep 0.5
done
echo "${used}"

echo "-- N: what the server and the reader's own query read is unchanged"
echo -n "N1 the reader's external table (2 3): "; http "${U}" allowed "SELECT tenant FROM allowed ORDER BY tenant" "2
3"
echo -n "N2 the reader's own IN reads it, the policy does not (0): "
http "${U}" allowed "SELECT count() FROM protected_sub WHERE tenant IN allowed" "2
3"
echo -n "N3 the reader's temporary table (2): "; session \
    "CREATE TEMPORARY TABLE allowed (tenant UInt8) AS SELECT 2" \
    "SELECT tenant FROM allowed"
for local in 1 0; do
    echo -n "N4 GLOBAL IN in the policy, prefer_localhost_replica = ${local} (t1): "
    http "${U}" allowed "SELECT DISTINCT secret FROM protected_glob ORDER BY secret SETTINGS prefer_localhost_replica = ${local}" 2
done
for local in 0 1; do
    echo -n "N5 GLOBAL IN of the reader, prefer_localhost_replica = ${local} (t1): "
    http "${U}" allowed "SELECT DISTINCT secret FROM remote('127.0.0.{1,2}', ${DB}, protected_sub, '${U}')
        WHERE tenant GLOBAL IN (SELECT tenant FROM ${DB}.protected_sub) ORDER BY secret SETTINGS prefer_localhost_replica = ${local}" 2
done
echo -n "N6 parallel replicas, IN with a subquery (t1): "
http "${U}" allowed "SELECT secret FROM protected_sub WHERE tenant IN (SELECT tenant FROM ${DB}.allowed) ORDER BY secret
    SETTINGS ${PR_SETTINGS}, parallel_replicas_plan_based = 0, parallel_replicas_allow_in_with_subquery = 1" 2
echo -n "N7 the shards ignore the external table shipped to them (t1): "
http "${U}" allowed_join "SELECT DISTINCT secret FROM remote('127.0.0.{1,2}', ${DB}, protected_jg, '${U}') ORDER BY secret SETTINGS prefer_localhost_replica = 0, ${AS_TEXT}" 2
echo -n "N8 a MATERIALIZED CTE in the policy (t1): "
http "${U}" allowed "SELECT DISTINCT secret FROM protected_mcte ORDER BY secret SETTINGS enable_materialized_cte = 1" 2
echo -n "N9 a MATERIALIZED CTE that a distributed read in the policy uses (t1): "
http "${U}" allowed "SELECT DISTINCT secret FROM protected_mcte2 ORDER BY secret SETTINGS enable_materialized_cte = 1, prefer_localhost_replica = 0" 2
# Same text as the policy's subquery, another table: if the two shared one set, NOT IN would return nothing.
echo -n "N10 the reader's NOT IN repeats the policy's subquery (t1): "
http "${U}" allowed "SELECT secret FROM protected_sub WHERE tenant NOT IN (SELECT tenant FROM allowed) ORDER BY secret" 2

echo "-- T: table functions in the policy"
echo -n "T1 view() (t1): "; http "${U}" allowed "SELECT secret FROM protected_tv ORDER BY secret" 2
# The columns of `view()` come from the table it reads: an external table of another type must not change them.
echo -n "T1 view() over an external table of another type (t1): "
http "${U}" allowed "SELECT secret FROM protected_tv ORDER BY secret" "[2]" "tenant Array(UInt8)"
# The same `view()` call of the reader reads its two-row external table, and the policy does not reuse it.
echo -n "T1 view() also called by the reader (t1): "
http "${U}" allowed "SELECT secret FROM protected_tv WHERE (SELECT count() FROM view(SELECT tenant FROM allowed)) = 2 ORDER BY secret" "[2]
[3]" "tenant Array(UInt8)"
echo -n "T2 remote(), whose query text the remote server resolves (t1): "
http "${U}" allowed "SELECT secret FROM protected_tr ORDER BY secret SETTINGS prefer_localhost_replica = 0" 2
echo -n "T3 timeSeriesTags() resolves its table name in the database (t1): "
http "${U}" allowed_ts "SELECT secret FROM protected_ts ORDER BY secret" 2
# CREATE VIEW does not qualify the table name in the string literal of `joinGet`, so `pvj` reads a bare `allowed_join`.
echo -n "T4 a parameterized view in the policy (t1): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, 2" \
    "SELECT secret FROM protected_pvj ORDER BY secret"
echo -n "T4 the columns of a parameterized view, over a temporary table of another type (t1 t2 t3): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok Bool) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, true" \
    "SELECT secret FROM protected_pvt ORDER BY secret"
# The same call in the reader's query reads the reader's table: if the two shared one set or scalar, the result would be empty.
echo -n "T5 the reader repeats the policy's view() (t1): "
http "${U}" allowed "SELECT secret FROM protected_tv WHERE tenant NOT IN (SELECT tenant FROM view(SELECT tenant FROM allowed)) ORDER BY secret" 2
echo -n "T5 the reader repeats the policy's remote() (t1): "
http "${U}" allowed "SELECT secret FROM protected_tr
    WHERE tenant NOT IN (SELECT tenant FROM remote('127.0.0.2', view(SELECT tenant FROM allowed), '${U}')) ORDER BY secret SETTINGS prefer_localhost_replica = 0" 2
echo -n "T5 the reader repeats the policy's scalar view() (t1): "
http "${U}" allowed "SELECT secret FROM protected_tvs WHERE NOT has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed)), tenant) ORDER BY secret" 2
echo -n "T5 the reader repeats the policy's parameterized view (t1): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, 2" \
    "SELECT secret FROM protected_pvj WHERE tenant NOT IN (SELECT tenant FROM pvj(p = 1)) ORDER BY secret"

echo "-- V: a view in the policy whose query names a table without a database"
echo -n "V1 IN the view (t1): "; http "${U}" allowed "SELECT secret FROM protected_vb ORDER BY secret" 2
echo -n "V1 IN the view, temporary table (t1): "; session \
    "CREATE TEMPORARY TABLE allowed (tenant UInt8) AS SELECT 2" \
    "SELECT secret FROM protected_vb ORDER BY secret"
# The same view in the reader's query reads the reader's table: if the two shared one set or scalar, the result would be empty.
echo -n "V2 the reader repeats the policy's IN the view (t1): "
http "${U}" allowed "SELECT secret FROM protected_vb WHERE tenant NOT IN ${VB} ORDER BY secret" 2
echo -n "V2 the reader repeats the policy's subquery over the view (t1): "
http "${U}" allowed "SELECT secret FROM protected_vbq WHERE tenant NOT IN (SELECT tenant FROM ${VB}) ORDER BY secret" 2
echo -n "V2 the reader repeats the policy's scalar over the view (t1): "
http "${U}" allowed "SELECT secret FROM protected_vbs WHERE NOT has((SELECT groupArray(tenant) FROM ${VB}), tenant) ORDER BY secret" 2
# The reader's scalar over its own table r has the text of the scalar over the working table r in the view.
echo -n "V3 the reader repeats the scalar of a recursive CTE in the view (t1): "
http "${U}" r "SELECT secret FROM protected_vr WHERE has((SELECT groupArray(tenant) FROM r), tenant) OR tenant = 1 ORDER BY secret" 2
echo -n "V3 the same with a temporary table (t1): "; session \
    "CREATE TEMPORARY TABLE r (tenant UInt8) AS SELECT 2" \
    "SELECT secret FROM protected_vr WHERE has((SELECT groupArray(tenant) FROM r), tenant) OR tenant = 1 ORDER BY secret"

echo "-- Q: the policy does not use the query result cache, which the reader fills"
CACHE="use_query_cache = 1, query_cache_for_subqueries = 1, query_cache_ttl = 600, query_cache_nondeterministic_function_handling = 'save',
    query_cache_system_table_handling = 'save', rewrite_in_to_join = 0"
# A concurrent SYSTEM CLEAR QUERY CACHE may remove the entry of the reader.
for _ in {1..10}; do
    q1=$(session \
        "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, 2" \
        "SELECT count() FROM numbers(4) WHERE number IN (SELECT tenant FROM pvj(p = 1)) SETTINGS ${CACHE}" \
        "SELECT count() FROM system.query_cache WHERE is_subquery AND query LIKE '%${DB}.pvj%'" \
        "SELECT secret FROM protected_pvj ORDER BY secret SETTINGS ${CACHE}")
    [[ "${q1}" == "1 1 "* ]] && break
done
echo "Q1 the reader caches the policy's subquery over its temporary table (1 1 t1): ${q1}"
for form in sub vd vn; do
    echo -n "Q2 ${form}, before a change of the policy's table (t1): "; session "SELECT secret FROM protected_${form} ORDER BY secret SETTINGS ${CACHE}"
done
${CLICKHOUSE_CLIENT} --multiquery --query "TRUNCATE TABLE allowed; INSERT INTO allowed VALUES (3)"
for form in sub vd vn; do
    echo -n "Q2 ${form}, after it (t3): "; session "SELECT secret FROM protected_${form} ORDER BY secret DESC SETTINGS ${CACHE}"
done
