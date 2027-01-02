#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Every query starts a new pager, so a pager that fails must not affect the next query.
QUERIES="
    SELECT 1; -- { clientError CHILD_WAS_NOT_EXITED_NORMALLY }
    SELECT 2; -- { clientError CHILD_WAS_NOT_EXITED_NORMALLY }
"

$CLICKHOUSE_CLIENT --pager 'cat; exit 1' --query "$QUERIES"
$CLICKHOUSE_LOCAL --pager 'cat; exit 1' --query "$QUERIES"
