#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The catch-all query handler of the HTTP interface is registered last, after every
# configuration-defined and SQL-defined handler, so its filter only decides requests that no handler
# owns. Each request below decides one condition of that filter and is answered differently because
# of it:
#   - an `OPTIONS` request is a CORS preflight and is claimed for any path, without authentication
#     and without a query (a request for the communication options of a resource, RFC 9110 9.3.7);
#   - a path-style request is claimed only while the server-level `http_allow_path_requests` is on.
#     The documented effect of `0` is "every path that is not a configured handler returns 404
#     again", before authentication - see "Path routing settings" in
#     docs/concepts/features/connect-to-clickhouse/protocols/http/index.mdx;
#   - a request carrying an `Authorization` header is claimed only for a scheme ClickHouse
#     implements, plus the whole-header sentinel `never` (which makes the server ignore credentials,
#     see 03362_basic_auth_interactive_not_with_authorization_never). A scheme it does not implement
#     keeps the plain 404 of the fallback handler instead of a 403 from a handler that cannot
#     authenticate it.
# The per-user settings that decide how a routed path is then interpreted are pinned on the requests
# that have to deliver rows, so only the routing decision is under test here.

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
PATH_URL="${BASE_URL}/system/one.CSV"
AS_FILE="http_allow_database_as_path=1&http_allow_table_as_file=1"

echo '-- preflight of a path no handler owns'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -X OPTIONS "${PATH_URL}"
echo -n 'allow-origin: '
${CLICKHOUSE_CURL} -sS -D - -o /dev/null -X OPTIONS "${PATH_URL}" | grep -c -i '^access-control-allow-origin: \*'

echo '-- the path is routed to the query handler'
${CLICKHOUSE_CURL} -sS "${PATH_URL}?${AS_FILE}"

echo '-- Authorization: never keeps the path routed'
${CLICKHOUSE_CURL} -sS -H 'Authorization: never' "${PATH_URL}?${AS_FILE}"

echo '-- an implemented scheme keeps the path routed, authentication then decides'
${CLICKHOUSE_CURL} -sS -H 'Authorization: nEgOtIaTe' "${PATH_URL}" | grep -o -m1 'AUTHENTICATION_FAILED'

echo '-- `never` is the whole header, not a scheme with a parameter'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -H 'Authorization: never x' "${PATH_URL}"

echo '-- AWS Signature Version 4 is implemented, so the path stays routed and authentication rejects it'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' \
    -H 'Authorization: AWS4-HMAC-SHA256 Credential=user/20260101/us-east-1/s3/aws4_request' "${PATH_URL}"

echo '-- a scheme ClickHouse does not implement is not claimed'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -H 'Authorization: Digest username="user"' "${PATH_URL}"

# A second HTTP listener, with the server-level flag off. clickhouse-local builds the same handler
# factory as the server, so the flag can be decided without a second clickhouse-server process.
# `--http_port 0` leaves the port to the OS, so parallel copies of this test cannot collide on one;
# the bound port is read back from `getServerPort`. `--interactive` with a FIFO on standard input
# keeps the listener up until that FIFO is closed, which ends the process through its normal
# shutdown path; a FIFO for standard output carries the port back without a waiting loop. Both FIFOs
# are opened for reading and writing here, so neither side can block on the other. Descriptors 8 and
# 9 carry them, because `shell_config.sh` keeps descriptor 3 for `BASH_XTRACEFD` under `--trace`.
in_fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_catch_all_in"
out_fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_catch_all_out"
rm -f "$in_fifo" "$out_fifo"
mkfifo "$in_fifo" "$out_fifo"
exec 8<>"$in_fifo"
exec 9<>"$out_fifo"

$CLICKHOUSE_LOCAL --listen_host 127.0.0.1 --tcp_port 0 --http_port 0 --interactive \
    --query "SYSTEM START LISTEN HTTP; SELECT getServerPort('http_port') FORMAT TSV" \
    -- --http_allow_path_requests=0 < "$in_fifo" 8>&- 9>&- > "$out_fifo" 2>/dev/null &
local_pid=$!

cleanup() {
    exec 8>&-
    exec 9<&-
    wait "$local_pid" 2>/dev/null
    rm -f "$in_fifo" "$out_fifo"
}
trap cleanup EXIT

read -t 60 -r off_port <&9

echo '-- http_allow_path_requests=0: the same path is not claimed at all'
if [ -z "$off_port" ]; then
    echo "the second listener did not report its port"
else
    OFF_URL="http://127.0.0.1:${off_port}"
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' "${OFF_URL}/system/one.CSV?${AS_FILE}"
    echo -n 'query form: '
    ${CLICKHOUSE_CURL} -sS "${OFF_URL}/?query=SELECT%201"
    echo -n 'preflight: '
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -X OPTIONS "${OFF_URL}/system/one.CSV"
fi
