#!/usr/bin/env bash
# Tags: shard, no-fasttest
# The second part of 06155_row_policy_ignores_external_tables: the row policy filter reaches the table that it names
# without a database through a table function or a view, or the reader caches the result of the filter's subquery.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB=${CLICKHOUSE_DATABASE}
# Users and policies are server-global.
U="u_${DB}"
POLICY="rp_${DB}"
VB="${DB}_vb.allowed_vb"

FORMS="sub tv tr ts pvj pvt tvs vb vbq vbs vr vd vn"

function cleanup()
{
    local policied="" tables=""
    for form in ${FORMS}; do
        policied+="${DB}.protected_${form}, "
        tables+="protected_${form}, "
    done
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${POLICY} ON ${policied%, };
    DROP USER IF EXISTS ${U};
    DROP DATABASE IF EXISTS ${DB}_vb;
    DROP TABLE IF EXISTS ${tables} pvj, allowed_vr, allowed_vd, allowed_vn, allowed, allowed_join, allowed_ts;
    "
}
trap cleanup EXIT

SETUP="
SET async_insert = 0;
CREATE TABLE allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO allowed VALUES (1);
CREATE TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant);
INSERT INTO allowed_join VALUES (1, 1);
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

-- The servers that a remote read reaches resolve a table name without a database in the default database of the user.
CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${DB};
GRANT SELECT ON ${DB}.*, SELECT ON ${VB}, SELECT ON system.query_cache,
    CREATE TEMPORARY TABLE, CREATE ARBITRARY TEMPORARY TABLE, REMOTE ON *.*, TABLE ENGINE ON Memory, TABLE ENGINE ON Join TO ${U};
"

for form in ${FORMS}; do
    SETUP+="
    CREATE TABLE protected_${form} (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO protected_${form} VALUES (1, 't1'), (2, 't2'), (3, 't3');"
done

# Every policy names the table `allowed` (or `allowed_join`, `allowed_ts`) without a database.
function create_policy()
{
    local on=$1 condition=$2
    SETUP+="CREATE ROW POLICY ${POLICY} ON ${on} USING ${condition} TO ${U};"
}
create_policy "${DB}.protected_sub" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${DB}.protected_tv" "tenant IN (SELECT tenant FROM view(SELECT tenant FROM allowed))"
create_policy "${DB}.protected_tr" "tenant IN (SELECT tenant FROM remote('127.0.0.2', view(SELECT tenant FROM allowed), '${U}'))"
create_policy "${DB}.protected_ts" "tenant IN (SELECT count() + 1 FROM timeSeriesTags(allowed_ts))"
create_policy "${DB}.protected_pvj" "tenant IN (SELECT tenant FROM pvj(p = 1))"
# Passes every row while the column of `pvj` has the type of the real `allowed_join`.
create_policy "${DB}.protected_pvt" "(SELECT any(toTypeName(tenant)) FROM pvj(p = 1)) = 'UInt8'"
create_policy "${DB}.protected_tvs" "has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed)), tenant)"
create_policy "${DB}.protected_vb" "tenant IN ${VB}"
create_policy "${DB}.protected_vbq" "tenant IN (SELECT tenant FROM ${VB})"
create_policy "${DB}.protected_vbs" "has((SELECT groupArray(tenant) FROM ${VB}), tenant)"
create_policy "${DB}.protected_vr" "tenant IN allowed_vr"
create_policy "${DB}.protected_vd" "tenant IN (SELECT tenant FROM allowed_vd)"
create_policy "${DB}.protected_vn" "tenant IN (SELECT tenant FROM allowed_vn)"
${CLICKHOUSE_CLIENT} --multiquery --query "${SETUP}"

READER_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?database=${DB}&user=${U}"

function result()
{
    grep -oE '^t[0-9]$|^[0-9]+$|UNKNOWN_TABLE|UNEXPECTED_TABLE_ENGINE|ILLEGAL_TYPE_OF_ARGUMENT|Code: [0-9]+' | xargs
}

# A query of the reader, which supplies the external table `name` with the rows `data`.
function http()
{
    local name=$1 query=$2 data=$3 structure=${4:-tenant UInt8}
    echo "${data}" | ${CLICKHOUSE_CURL} -sS --form-string "query=${query}" -F "${name}=@-;" \
        "${READER_URL}&${name}_structure=${structure// /+}&${name}_format=TSV" 2>&1 | result
}

# Every argument is a statement of one session.
function session()
{
    local url="${READER_URL}&session_id=${DB}_${RANDOM}_${RANDOM}"
    while [ $# -gt 0 ]; do
        ${CLICKHOUSE_CURL} -sS --form-string "query=$1" "${url}&close_session=$(($# == 1))" 2>&1
        shift
    done | result
}

echo "-- A: the policy reads the table of the database catalog (t1)"
A1=""
for form in ${FORMS}; do
    A1+="SELECT 'A1 ${form}: ' || arrayStringConcat(arraySort(groupUniqArray(secret)), ' ') FROM protected_${form};"
done
${CLICKHOUSE_CLIENT_BINARY} --host "${CLICKHOUSE_HOST}" --port "${CLICKHOUSE_PORT_TCP}" --database "${DB}" --user "${U}" --multiquery --query "${A1}" 2>&1

echo "-- T: table functions in the policy"
echo -n "T1 view() (t1): "; http allowed "SELECT secret FROM protected_tv ORDER BY secret" 2
# The columns of `view()` come from the table it reads: an external table of another type must not change them.
echo -n "T1 view() over an external table of another type (t1): "
http allowed "SELECT secret FROM protected_tv ORDER BY secret" "[2]" "tenant Array(UInt8)"
# The same `view()` call of the reader reads its two-row external table, and the policy does not reuse it.
echo -n "T1 view() also called by the reader (t1): "
http allowed "SELECT secret FROM protected_tv WHERE (SELECT count() FROM view(SELECT tenant FROM allowed)) = 2 ORDER BY secret" "[2]
[3]" "tenant Array(UInt8)"
echo -n "T2 remote(), whose query text the remote server resolves (t1): "
http allowed "SELECT secret FROM protected_tr ORDER BY secret SETTINGS prefer_localhost_replica = 0" 2
echo -n "T3 timeSeriesTags() resolves its table name in the database (t1): "
http allowed_ts "SELECT secret FROM protected_ts ORDER BY secret" 2
# CREATE VIEW does not qualify the table name in the string literal of `joinGet`, so `pvj` reads a bare `allowed_join`.
echo -n "T4 a parameterized view in the policy (t1): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, 2" \
    "SELECT secret FROM protected_pvj ORDER BY secret"
echo -n "T4 the columns of a parameterized view, over a temporary table of another type (t1 t2 t3): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok Bool) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, true" \
    "SELECT secret FROM protected_pvt ORDER BY secret"
# The same call in the reader's query reads the reader's table: if the two shared one set or scalar, the result would be empty.
echo -n "T5 the reader repeats the policy's view() (t1): "
http allowed "SELECT secret FROM protected_tv WHERE tenant NOT IN (SELECT tenant FROM view(SELECT tenant FROM allowed)) ORDER BY secret" 2
echo -n "T5 the reader repeats the policy's remote() (t1): "
http allowed "SELECT secret FROM protected_tr
    WHERE tenant NOT IN (SELECT tenant FROM remote('127.0.0.2', view(SELECT tenant FROM allowed), '${U}')) ORDER BY secret SETTINGS prefer_localhost_replica = 0" 2
echo -n "T5 the reader repeats the policy's scalar view() (t1): "
http allowed "SELECT secret FROM protected_tvs WHERE NOT has((SELECT groupArray(tenant) FROM view(SELECT tenant FROM allowed)), tenant) ORDER BY secret" 2
echo -n "T5 the reader repeats the policy's parameterized view (t1): "; session \
    "CREATE TEMPORARY TABLE allowed_join (tenant UInt8, ok UInt8) ENGINE = Join(ANY, LEFT, tenant) AS SELECT 1, 2" \
    "SELECT secret FROM protected_pvj WHERE tenant NOT IN (SELECT tenant FROM pvj(p = 1)) ORDER BY secret"

echo "-- V: a view in the policy whose query names a table without a database"
echo -n "V1 IN the view (t1): "; http allowed "SELECT secret FROM protected_vb ORDER BY secret" 2
echo -n "V1 IN the view, temporary table (t1): "; session \
    "CREATE TEMPORARY TABLE allowed (tenant UInt8) AS SELECT 2" \
    "SELECT secret FROM protected_vb ORDER BY secret"
# The same view in the reader's query reads the reader's table: if the two shared one set or scalar, the result would be empty.
echo -n "V2 the reader repeats the policy's IN the view (t1): "
http allowed "SELECT secret FROM protected_vb WHERE tenant NOT IN ${VB} ORDER BY secret" 2
echo -n "V2 the reader repeats the policy's subquery over the view (t1): "
http allowed "SELECT secret FROM protected_vbq WHERE tenant NOT IN (SELECT tenant FROM ${VB}) ORDER BY secret" 2
echo -n "V2 the reader repeats the policy's scalar over the view (t1): "
http allowed "SELECT secret FROM protected_vbs WHERE NOT has((SELECT groupArray(tenant) FROM ${VB}), tenant) ORDER BY secret" 2
# The reader's scalar over its own table r has the text of the scalar over the working table r in the view.
echo -n "V3 the reader repeats the scalar of a recursive CTE in the view (t1): "
http r "SELECT secret FROM protected_vr WHERE has((SELECT groupArray(tenant) FROM r), tenant) OR tenant = 1 ORDER BY secret" 2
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
