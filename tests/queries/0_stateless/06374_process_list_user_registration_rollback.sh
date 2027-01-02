#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Use a private process so another query cannot consume the one-shot failpoint.
err=$(mktemp "${CLICKHOUSE_TMP}/process_list_registration.XXXXXX")
trap 'rm -f -- "$err"' EXIT

# The next query must be admitted under both limits. Only the current query should be in the list.
${CLICKHOUSE_LOCAL} --ignore-error --query "
    SYSTEM ENABLE FAILPOINT process_list_fail_user_registration;
    SELECT 'unexpected success';
    SELECT 42 SETTINGS max_concurrent_queries_for_user = 1, max_concurrent_queries_for_all_users = 1;
    SELECT count() FROM system.processes;
" 2>"$err"
grep -q 'MEMORY_LIMIT_EXCEEDED' "$err"
