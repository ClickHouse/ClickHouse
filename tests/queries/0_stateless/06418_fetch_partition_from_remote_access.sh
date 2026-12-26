#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the ALTER runs with no user there, so the grants of the local user are not checked.

# Access checks for remote `ATTACH` and `FETCH`
# - the user of the other server (the one in the arguments) needs BACKUP for the source table;
# - the user of this server needs ALTER FETCH PARTITION and INSERT for the destination table and the REMOTE source;
# - the password in the arguments is not written to the logs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
remote_user="remote_user_06418_${CLICKHOUSE_DATABASE}"
local_user="local_user_06418_${CLICKHOUSE_DATABASE}"
password="password_06418_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $remote_user, $local_user"
${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS fetch_access_src;
DROP TABLE IF EXISTS fetch_access_dst;
CREATE TABLE fetch_access_src (k UInt64, s String) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k;
CREATE TABLE fetch_access_dst (k UInt64, s String) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k;
INSERT INTO fetch_access_src SELECT number, toString(number) FROM numbers(100);
CREATE USER $remote_user IDENTIFIED BY '$password';
CREATE USER $local_user;
"

# Prints the result of a query: `ok`, or the name of the error.
run()
{
    local out
    if out=$("$@" 2>&1)
    then
        echo "ok"
    else
        echo "$out" | grep -o -m1 -E 'ACCESS_DENIED|AUTHENTICATION_FAILED|REQUIRED_PASSWORD|WRONG_PASSWORD' | head -1
    fi
}

attach="ALTER TABLE $db.fetch_access_dst ATTACH PARTITION 0 FROM remote('127.0.0.1', $db.fetch_access_src, '$remote_user', '$password')"
fetch=${attach/ATTACH/FETCH}

echo "the user of the other server"
echo "without BACKUP: $(run ${CLICKHOUSE_CLIENT} -q "$attach")"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON $db.fetch_access_src TO $remote_user"
echo "with SELECT only: $(run ${CLICKHOUSE_CLIENT} -q "$attach")"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM fetch_access_dst"
${CLICKHOUSE_CLIENT} -q "GRANT BACKUP ON $db.fetch_access_src TO $remote_user"
echo "with BACKUP: $(run ${CLICKHOUSE_CLIENT} -q "$attach")"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM fetch_access_dst"
echo "with a wrong password: $(run ${CLICKHOUSE_CLIENT} -q "ALTER TABLE $db.fetch_access_dst ATTACH PARTITION 0 FROM remote('127.0.0.1', $db.fetch_access_src, '$remote_user', 'wrong_$password')")"

echo "the user of this server"
echo "without grants: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$attach")"
${CLICKHOUSE_CLIENT} -q "GRANT ALTER FETCH PARTITION ON $db.fetch_access_dst TO $local_user"
echo "with ALTER FETCH PARTITION: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$attach")"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON $db.fetch_access_dst TO $local_user"
echo "with INSERT: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$attach")"
echo "fetch without REMOTE: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$fetch")"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM fetch_access_dst"
${CLICKHOUSE_CLIENT} -q "GRANT REMOTE ON *.* TO $local_user"
echo "with REMOTE: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$attach")"
echo "fetch with REMOTE: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$fetch")"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM fetch_access_dst"

${CLICKHOUSE_CLIENT} -q "REVOKE ALTER FETCH PARTITION ON $db.fetch_access_dst FROM $local_user"
echo "attach without ALTER FETCH PARTITION: $(run ${CLICKHOUSE_CLIENT} --user "$local_user" -q "$attach")"

echo "the password is not in the logs"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
SELECT countIf(query LIKE '%$password%') AS with_password,
       countIf(query LIKE '%ATTACH PARTITION%[HIDDEN]%') > 0,
       countIf(query LIKE '%FETCH PARTITION%[HIDDEN]%') > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query LIKE '%PARTITION%fetch\\_access\\_src%' AND query NOT LIKE '%system.query_log%'
"

${CLICKHOUSE_CLIENT} -q "DROP USER $remote_user, $local_user"
${CLICKHOUSE_CLIENT} -q "
DROP TABLE fetch_access_src;
DROP TABLE fetch_access_dst;
"
