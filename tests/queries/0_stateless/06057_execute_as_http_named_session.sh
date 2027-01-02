#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the interserver `<secret>` requires SSL, which the fast test build does not have

# After the session form of `EXECUTE AS` in an HTTP named session, the following requests of that session
# must run as the target user: `currentUser`, row policies using it, the user the shards of a cluster with
# an interserver secret run the query as, and the access rights of a background query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04666_run_query_in_background.lib
. "$CUR_DIR"/04666_run_query_in_background.lib

gw="gw_${CLICKHOUSE_DATABASE}"
target="t_${CLICKHOUSE_DATABASE}"
target2="t2_${CLICKHOUSE_DATABASE}"
target3="t3_${CLICKHOUSE_DATABASE}"
session="session_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        DROP ROW POLICY IF EXISTS p_u ON ${CLICKHOUSE_DATABASE}.u;
        DROP ROW POLICY IF EXISTS p_x_target, p_x_gw ON ${CLICKHOUSE_DATABASE}.x;
        DROP USER IF EXISTS ${gw}, ${target}, ${target2}, ${target3};
    "
}

# Runs the query $1 over HTTP as the user $2, in the named session $3 if it is given, with the URL parameters $4.
function http()
{
    local query=$1 user=$2 session_id=${3:-} params=${4:-}
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}${session_id:+&session_id=$session_id}${params}" -d "$query"
}

cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE USER ${gw} IDENTIFIED WITH no_password;
    CREATE USER ${target} IDENTIFIED WITH no_password;
    GRANT IMPERSONATE ON ${target} TO ${gw};
    CREATE USER ${target2} IDENTIFIED WITH no_password;
    GRANT IMPERSONATE ON ${target2} TO ${gw};
    CREATE USER ${target3} IDENTIFIED WITH no_password;
    GRANT IMPERSONATE ON ${target3} TO ${gw};

    CREATE TABLE u (owner String) ENGINE = MergeTree ORDER BY owner;
    INSERT INTO u VALUES ('${gw}'), ('${target}');
    CREATE ROW POLICY p_u ON u USING owner = currentUser() TO ${gw}, ${target};

    CREATE TABLE x (v UInt8) ENGINE = MergeTree ORDER BY v;
    INSERT INTO x VALUES (1), (2), (3);
    CREATE ROW POLICY p_x_target ON x USING v = 1 TO ${target};
    CREATE ROW POLICY p_x_gw ON x USING 1 TO ${gw};
    CREATE TABLE dx AS x ENGINE = Distributed(test_cluster_interserver_secret, ${CLICKHOUSE_DATABASE}, x);

    CREATE TABLE out (via String, who String, vs Array(UInt8)) ENGINE = MergeTree ORDER BY via;

    GRANT SELECT ON u TO ${gw}, ${target};
    GRANT SELECT ON x TO ${gw}, ${target};
    GRANT SELECT ON dx TO ${gw}, ${target};
    GRANT INSERT ON out TO ${gw}, ${target};
"

dx_query="SELECT groupArray(v) FROM (SELECT v FROM dx ORDER BY v) SETTINGS prefer_localhost_replica = 0, serialize_query_plan = 0"

echo "-- HTTP named session, after EXECUTE AS"
http "EXECUTE AS ${target}" "${gw}" "${session}"
http "SELECT currentUser() = '${target}', authenticatedUser() = '${gw}'" "${gw}" "${session}"
http "SELECT groupArray(owner) = ['${target}'] FROM u" "${gw}" "${session}"
http "${dx_query}" "${gw}" "${session}"
http "SELECT groupArray(v) FROM (SELECT v FROM x ORDER BY v)" "${gw}" "${session}"

echo "-- the target user directly"
http "${dx_query}" "${target}"

echo "-- another named session without EXECUTE AS"
http "SELECT currentUser() = '${gw}'" "${gw}" "${session}_other"

echo "-- a named session whose EXECUTE AS target is dropped"
http "EXECUTE AS ${target2}" "${gw}" "${session}_dropped"
# This request also stores the access rights of the session's user in the session.
http "SELECT currentUser() = '${target2}'" "${gw}" "${session}_dropped"
$CLICKHOUSE_CLIENT -q "DROP USER ${target2}"
http "SELECT currentUser()" "${gw}" "${session}_dropped" | grep -c 'ACCESS_ENTITY_NOT_FOUND'

echo "-- a named session whose EXECUTE AS target is dropped still expires"
http "EXECUTE AS ${target3}" "${gw}" "${session}_expires" "&session_timeout=3"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP USER ${target3}"
http "SELECT currentUser()" "${gw}" "${session}_expires" | grep -c 'ACCESS_ENTITY_NOT_FOUND'
# Every request in a live session restarts its timeout, so check less often than it expires.
for _ in {1..10}; do
    sleep 5
    http "SELECT 1" "${gw}" "${session}_expires" "&session_check=1" | grep -q 'SESSION_NOT_FOUND' && break
done
http "SELECT currentUser() = '${gw}'" "${gw}" "${session}_expires"

echo "-- background queries after EXECUTE AS"
bg_select="currentUser(), groupArray(v) FROM (SELECT v FROM x ORDER BY v)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${gw}&session_id=${session}&async_insert=0&run_query_in_background=1&query_id=bg_http_${CLICKHOUSE_DATABASE}" \
    -d "INSERT INTO out SELECT 'http', ${bg_select}"
$CLICKHOUSE_CLIENT --user "${gw}" --async_insert 0 -m -q "
    EXECUTE AS ${target};
    INSERT INTO out SETTINGS run_query_in_background = 1 SELECT 'native', ${bg_select};
"
wait_for "count() = 2 FROM out"
$CLICKHOUSE_CLIENT -q "SELECT via, who = '${target}', vs FROM out ORDER BY via"
wait_for_query_log "$(finished_in_query_log "bg_http_${CLICKHOUSE_DATABASE}")"
$CLICKHOUSE_CLIENT -q "
    SELECT user = '${target}', initial_user = '${target}' FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = 'bg_http_${CLICKHOUSE_DATABASE}' AND type = 'QueryFinish'"

cleanup
