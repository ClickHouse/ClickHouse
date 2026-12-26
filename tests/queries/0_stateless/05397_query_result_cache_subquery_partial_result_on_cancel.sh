#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# A subquery must not cache a partial result after the first client cancel.
# Reject the subquery's cache opt-in before execution, even when the outer
# query has caching disabled. https://github.com/ClickHouse/ClickHouse/issues/124409
tag="${CLICKHOUSE_DATABASE}_query_cache_partial_result_on_cancel_$$"
if error=$($CLICKHOUSE_CLIENT --partial_result_on_first_cancel=1 --query_cache_tag="$tag" -q "
    SELECT sum(number) FROM (SELECT number FROM numbers(100) SETTINGS use_query_cache = 1)
    SETTINGS use_query_cache = 0" 2>&1); then
    echo "Expected the subquery cache opt-in to be rejected" >&2
    exit 1
fi
if [[ "$error" != *"BAD_ARGUMENTS"* || "$error" != *"use_query_cache and partial_result_on_first_cancel cannot be used together"* ]]; then
    echo "$error" >&2
    exit 1
fi

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.query_cache WHERE tag = '$tag' AND is_subquery SETTINGS use_query_cache = 0"
