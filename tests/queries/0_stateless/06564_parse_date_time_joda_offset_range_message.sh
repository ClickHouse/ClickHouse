#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The error has the number that is out of range, not the byte after the end of the string.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT parseDateTimeInJodaSyntax(materialize('+1299'), 'Z')" | grep -aoE 'not in range \[0, [0-9]+\]: [0-9]+'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT parseDateTime64InJodaSyntax(materialize('+1234'), 'ZZZZ')" | grep -aoE 'not in range \[0, [0-9]+\]: [0-9]+'
