#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

echo "We can add a new header:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/?http_response_headers={'My-New-Header':'Hello,+world.'}" -d "SELECT 1" 2>&1 | grep -i 'My-New'

echo "It works even with the settings clause:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My-New-Header':'Hello, world.'}\$\$" 2>&1 | grep -i 'My-New'

echo "Check the default header value:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1" 2>&1 | grep -i 'Content-Type' | grep -v -i 'Access-Control-Expose-Headers'

echo "Check that we can override it:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/?http_response_headers={'Content-Type':'image/png'}" -d "SELECT 1" 2>&1 | grep -i 'Content-Type' | grep -v -i 'Access-Control-Expose-Headers'

echo "It does not allow bad characters:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My-New-Header':'Hello,\n\nworld.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My\rNew-Header':'Hello, world.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My-New-Header':'Hello,\x7Fworld.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My\x7FNew-Header':'Hello, world.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/?http_response_headers={'My-New-Header':'Hello,%7Fworld.'}" -d "SELECT 1" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'X-A: B':'Hello, world.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'My New-Header':'Hello, world.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'':'Hello, world.'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'

echo "It does not let duplicate entries:"
${CLICKHOUSE_CURL} -sS --globoff -v "http://localhost:8123/" -d "SELECT 1 SETTINGS http_response_headers = \$\${'a':'b','a':'c'}\$\$" 2>&1 | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS http_response_headers = \$\${'X-A':'1','x-a':'2'}\$\$" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS http_response_headers = \$\${'X-A':'1','X-B':'2'}\$\$" | grep -i -c -E '^X-(A|B):'

echo "It does not allow the headers that control the framing or the connection:"
for header in "'Content-Length':'0'" "'Transfer-Encoding':'identity'" "'Connection':'close'" "'Keep-Alive':'timeout=1'" "'Upgrade':'h2c'" "'Trailer':'X-T'" "'TE':'trailers'" "'Proxy-Connection':'keep-alive'" "'content-length':'0'" "'TRANSFER-ENCODING':'identity'"; do
    ${CLICKHOUSE_CURL} -sS --max-time 10 "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS http_response_headers = \$\${${header}}\$\$" | grep -o -F 'BAD_ARGUMENTS'
done
${CLICKHOUSE_CURL} -sS --max-time 10 -G "${CLICKHOUSE_URL}" --data-urlencode "http_response_headers={'Content-Length':'0'}" --data-urlencode "query=SELECT 1" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS http_response_headers = \$\${'X-Connection':'1','Content-Length-Hint':'2'}\$\$" | grep -i -c -E '^(X-Connection|Content-Length-Hint):'
framing_session="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_03277_framing"
${CLICKHOUSE_CURL} -sS --max-time 10 "${framing_session}" -d "SET http_response_headers = \$\${'Connection':'close'}\$\$" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${framing_session}" -d "SET http_response_headers = \$\${'X-A':'1','x-a':'2'}\$\$" | grep -o -F 'BAD_ARGUMENTS'

echo "An invalid header rejects the query before it runs:"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_03277 (x UInt8) ENGINE = MergeTree ORDER BY x"
invalid='http_response_headers=%7B%27X%20Y%27%3A%27z%27%7D'
printf 'INSERT INTO t_03277 FORMAT TSV\n1\n' | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&${invalid}" --data-binary @- | grep -o -F 'BAD_ARGUMENTS'
printf "INSERT INTO t_03277 SETTINGS http_response_headers = \$\${'X Y':'z'}\$\$ FORMAT TSV\n2\n" | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=0" --data-binary @- | grep -o -F 'BAD_ARGUMENTS'
printf 'INSERT INTO t_03277 FORMAT TSV\n3\n' | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&http_response_headers=%7B%27X-Y%27%3A%27z%27%7D" --data-binary @-
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${invalid}" -d "CREATE TABLE t_03277_ddl (x UInt8) ENGINE = Memory" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&run_query_in_background=1&${invalid}" -d "CREATE TABLE t_03277_background (x UInt8) ENGINE = Memory" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_03277"
${CLICKHOUSE_CLIENT} -q "SELECT groupArray(x) FROM (SELECT x FROM t_03277 ORDER BY x)"
${CLICKHOUSE_CLIENT} -q "EXISTS TABLE t_03277_ddl; EXISTS TABLE t_03277_background"

echo "An error response carries no custom headers:"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&http_response_headers=%7B%27X-Y%27%3A%27z%27%7D" -d "SELECT * FROM t_03277_no_such_table" | grep -i '^X-Y:' | wc -l
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 1 SETTINGS http_response_headers = \$\${'X-Dup':'b','X-Dup':'c'}\$\$" | grep -i '^X-Dup:' | wc -l

echo "An invalid SET does not change the session:"
session="&session_id=${CLICKHOUSE_DATABASE}_03277"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET http_response_headers = \$\${'X Y':'z'}\$\$" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SELECT 1"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET http_response_headers = \$\${'X-Y':'z'}\$\$"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}${session}" -d "SELECT 2" | grep -i '^X-Y:' | wc -l
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET http_response_headers = DEFAULT"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}${session}" -d "SELECT 3" | grep -i '^X-Y:' | wc -l
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET http_response_headers = \$\${'X-Y':'z'}\$\$, http_response_headers = \$\${'X Y':'z'}\$\$" | grep -o -F 'BAD_ARGUMENTS'
profile="${CLICKHOUSE_DATABASE}_03277"
${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${profile} SETTINGS http_response_headers = \$\${'X Y':'z'}\$\$"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET profile = '${profile}'" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SELECT 4"

echo "A SET repairs a session whose user has an invalid value:"
user="u_${CLICKHOUSE_DATABASE}_03277"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user} SETTINGS PROFILE ${profile}"
user_session="${CLICKHOUSE_URL}&user=${user}&session_id=${CLICKHOUSE_DATABASE}_03277_user"
${CLICKHOUSE_CURL} -sS "${user_session}" -d "SELECT 5" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${user_session}" -d "SET http_response_headers = \$\${'X Y':'w'}\$\$" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${user_session}" -d "SET http_response_headers = DEFAULT"
${CLICKHOUSE_CURL} -sS "${user_session}" -d "SELECT 6"
${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE ${profile}"

echo "A SET profile keeps valid headers and fails on an invalid URL value without taking effect:"
rows_profile="${CLICKHOUSE_DATABASE}_03277_rows"
${CLICKHOUSE_CLIENT} -q "CREATE SETTINGS PROFILE ${rows_profile} SETTINGS max_result_rows = 2000"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}${session}" -d "SET http_response_headers = \$\${'X-Y':'z'}\$\$"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}${session}" -d "SET profile = '${rows_profile}'" | grep -i '^X-Y:' | wc -l
rows_session="${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_03277_rows"
${CLICKHOUSE_CURL} -sS "${rows_session}" -d "SET max_result_rows = 1000"
${CLICKHOUSE_CURL} -sS "${rows_session}&${invalid}" -d "SET profile = '${rows_profile}'" | grep -o -F 'BAD_ARGUMENTS'
${CLICKHOUSE_CURL} -sS "${rows_session}" -d "SELECT getSetting('max_result_rows')"
${CLICKHOUSE_CLIENT} -q "DROP SETTINGS PROFILE ${rows_profile}"
