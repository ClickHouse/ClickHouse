#!/usr/bin/env bash
# The checks which protect the query cache against storing wrong results (non-deterministic functions and system tables)
# apply only if the query cache can store the result. `clickhouse-local` has a query cache with zero limits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_LOCAL} --query "
    SELECT rand() >= 0 SETTINGS use_query_cache = true;
    SELECT count() FROM system.one SETTINGS use_query_cache = true;"
