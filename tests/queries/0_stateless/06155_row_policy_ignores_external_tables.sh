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

FORMS="sub tbl cte udf scalar ifscalar jg jgid alias valias glob mcte mcte2"

function cleanup()
{
    local policied="${DB}.v, ${DB}_star.*, ${DB}_star.allowed"
    local tables="v, protected_src"
    for form in ${FORMS}; do
        policied+=", ${DB}.protected_${form}"
        tables+=", protected_${form}"
    done
    tables+=", allowed_dist, allowed, allowed_join, allowed_wide"
    ${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP ROW POLICY IF EXISTS ${POLICY} ON ${policied};
    DROP USER IF EXISTS ${U}, ${RO};
    DROP FUNCTION IF EXISTS ${F};
    DROP DATABASE IF EXISTS ${DB}_other;
    DROP DATABASE IF EXISTS ${DB}_star;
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

CREATE DATABASE ${DB}_other;
CREATE TABLE ${DB}_other.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${DB}_other.allowed VALUES (3);

CREATE DATABASE ${DB}_star;
CREATE TABLE ${DB}_star.protected (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO ${DB}_star.protected VALUES (1, 't1'), (2, 't2'), (3, 't3');
CREATE TABLE ${DB}_star.allowed (tenant UInt8) ENGINE = Memory;
INSERT INTO ${DB}_star.allowed VALUES (1);

CREATE FUNCTION ${F} AS (t) -> t IN (SELECT tenant FROM allowed);

-- The servers that a remote read reaches resolve a table name without a database in the default database of the user.
CREATE USER ${U} NOT IDENTIFIED DEFAULT DATABASE ${DB};
CREATE USER ${RO} NOT IDENTIFIED DEFAULT DATABASE ${DB} SETTINGS readonly = 1;
GRANT SELECT ON ${DB}.*, SELECT ON ${DB}_other.*, SELECT ON ${DB}_star.* TO ${U}, ${RO};
GRANT CREATE TEMPORARY TABLE, CREATE ARBITRARY TEMPORARY TABLE, REMOTE ON *.*, TABLE ENGINE ON Memory, TABLE ENGINE ON Join TO ${U};
"

for form in ${FORMS} src; do
    SETUP+="
    CREATE TABLE protected_${form} (tenant UInt8, secret String) ENGINE = MergeTree ORDER BY tenant;
    INSERT INTO protected_${form} VALUES (1, 't1'), (2, 't2'), (3, 't3');"
done
SETUP+="
ALTER TABLE protected_scalar ADD PROJECTION p (SELECT tenant, secret ORDER BY secret);
ALTER TABLE protected_scalar MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE protected_alias ADD COLUMN ok UInt8 ALIAS joinGet('allowed_wide', 'ok', tenant);
-- A read through Merge computes an ALIAS column over a virtual column before the policy instead of expanding it there.
ALTER TABLE protected_valias ADD COLUMN ok UInt8 ALIAS if(_table = '', 0, joinGet('allowed_wide', 'ok', tenant));
CREATE VIEW v AS SELECT tenant, secret FROM protected_src;
"

# Every policy names the table `allowed` (or `allowed_join`, `allowed_wide`) without a database.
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
create_policy "${DB}.protected_mcte" "tenant IN (WITH m AS MATERIALIZED (SELECT tenant FROM allowed_dist) SELECT tenant FROM m WHERE tenant IN m)"
create_policy "${DB}.protected_mcte2" "tenant IN (WITH m AS MATERIALIZED (SELECT tenant FROM allowed) SELECT tenant FROM allowed_dist WHERE tenant IN (SELECT tenant FROM m) AND tenant IN (SELECT tenant FROM m))"
create_policy "${DB}.v" "tenant IN (SELECT tenant FROM allowed)"
create_policy "${DB}_star.*" "tenant IN (SELECT tenant FROM allowed)"
# The `ON ${DB}_star.*` policy applies to `${DB}_star.allowed` too; a permissive policy of its own lets it be read unfiltered.
create_policy "${DB}_star.allowed" "1"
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
# The policy reads `allowed` of the protected table's database, not of the reader's current database;
# the external table of the same name is ignored (t1).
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
