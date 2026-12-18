#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function basic_auth_status()
{
    ${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' -H "Authorization: Basic $1" "${CLICKHOUSE_URL}" -d 'SELECT 1'
}

echo 'Missing user and password separator'
basic_auth_status "$(printf '%s' 'fixture_user' | base64 | tr -d '\n')"

echo 'Invalid padding'
basic_auth_status "$(printf '%s' 'fixture_user:fixture_password' | base64 | tr -d '\n')==="
