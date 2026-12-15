#!/usr/bin/env bash

# Base64 in HTTP headers: RFC 2047 encoded words, and the `Basic` authentication scheme,
# both in the requests that the server receives and in the requests that it sends.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function header_value()
{
    ${CLICKHOUSE_CURL} -sS -H "X-Test: $1" "${CLICKHOUSE_URL}&allow_get_client_http_header=1" -d "SELECT getClientHTTPHeader('X-Test') AS value FORMAT JSONEachRow"
}

echo "-- Encoded words: every length of the last group"
header_value '=?UTF-8?B?YQ==?='
header_value '=?UTF-8?B?YWI=?='
header_value '=?UTF-8?B?YWJj?='
header_value '=?UTF-8?B?YWJjZA==?='
header_value '=?UTF-8?B?YWJjZGU=?='
header_value '=?UTF-8?B?YWJjZGVm?='

echo "-- Encoded words: bytes that are not ASCII, both characters 62 and 63 of the alphabet"
header_value '=?UTF-8?B?0J/RgNC40LLQtdGC?='
header_value '=?UTF-8?B?8J+Zgj4+Pz8/?='

echo "-- Encoded words: inside other text, and several in one value"
header_value 'before =?UTF-8?B?YWJj?= after'
header_value '=?UTF-8?B?YQ==?= =?UTF-8?B?YWI=?= =?UTF-8?Q?abc?='

echo "-- Encoded words: whitespace is skipped"
header_value '=?UTF-8?B?YW Jj ZA = =?='

echo "-- Encoded words: a long one"
${CLICKHOUSE_CURL} -sS -H "X-Test: =?UTF-8?B?$(printf 'eHl6%.0s' {1..1000})?=" "${CLICKHOUSE_URL}&allow_get_client_http_header=1" \
    -d "SELECT length(getClientHTTPHeader('X-Test') AS value), value = repeat('xyz', 1000)"

echo "-- Encoded words that are not valid Base64 are kept as they are"
header_value '=?UTF-8?B?YW*j?='
header_value '=?UTF-8?B?YQ?='
header_value 'a =?UTF-8?B?YWJj?= b =?UTF-8?B?YW*j?= c'

echo "-- Encoded words in the header of a response that the server receives"
${CLICKHOUSE_CLIENT} -q "SELECT s, _headers['X-Test'] FROM url('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1&http_response_headers=' || encodeURLComponent('{\'X-Test\':\'=?UTF-8?B?YW*j?= =?UTF-8?B?YWJj?=\'}'), LineAsString, 's String')"

USER_NAME="u_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER_NAME} IDENTIFIED WITH plaintext_password BY 'q', plaintext_password BY 'qw', plaintext_password BY 'q:e'"

function basic_auth()
{
    ${CLICKHOUSE_CURL} -sS -H "Authorization: Basic $1" "${CLICKHOUSE_URL}" -d "SELECT currentUser() = '${USER_NAME}'"
}

function basic_auth_status()
{
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -H "Authorization: Basic $1" "${CLICKHOUSE_URL}" -d "SELECT 1"
}

# The three passwords have the lengths 1, 2 and 3, so whatever the length of the user name is,
# the credentials end with every kind of the last group.
echo "-- Basic authentication: with the padding and without it"
for password in 'q' 'qw' 'q:e'
do
    padded=$(printf '%s' "${USER_NAME}:${password}" | base64 | tr -d '\n')
    basic_auth "${padded}"
    basic_auth "${padded%%=*}"
done

echo "-- Basic authentication: a wrong password, a password that is only a part of the right one"
basic_auth_status "$(printf '%s' "${USER_NAME}:x" | base64 | tr -d '\n')"
basic_auth_status "$(printf '%s' "${USER_NAME}:q:" | base64 | tr -d '\n')"

echo "-- Basic authentication: credentials that are not valid Base64"
${CLICKHOUSE_CURL} -sS -w '\n%{http_code}\n' -H 'Authorization: Basic ****' "${CLICKHOUSE_URL}" -d 'SELECT 1' | grep -o -E 'INCORRECT_DATA|^[0-9]{3}$'

echo "-- Basic authentication of the requests that the server sends"
for password in 'q' 'qw' 'q:e'
do
    ${CLICKHOUSE_CLIENT} -q "
        SELECT line = '${USER_NAME}'
        FROM url('http://${USER_NAME}:${password}@127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+currentUser()', LineAsString, 'line String')"
done

${CLICKHOUSE_CLIENT} -q "DROP USER ${USER_NAME}"
