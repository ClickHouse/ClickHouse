#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

profile="profile_06193_${CLICKHOUSE_DATABASE}"
tag="06193_${CLICKHOUSE_DATABASE}"
subquery="SELECT sum(number) FROM numbers(10000) SETTINGS use_query_cache = 1, max_rows_to_read = 0, read_overflow_mode = 'throw'"
union_query="SELECT sum(x) FROM (
    SELECT number AS x FROM numbers(10)
    UNION ALL
    SELECT number AS x FROM numbers(20)
    SETTINGS use_query_cache = 1, max_execution_time = 0, timeout_overflow_mode = 'throw'
)"
$CLICKHOUSE_CLIENT --query "
    DROP SETTINGS PROFILE IF EXISTS $profile;
    CREATE SETTINGS PROFILE $profile SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break';
"
trap '$CLICKHOUSE_CLIENT --query "DROP SETTINGS PROFILE IF EXISTS $profile"' EXIT

$CLICKHOUSE_CLIENT --query "
    SET enable_analyzer = 1, parallel_replicas_plan_based = 0, max_threads = 1, max_block_size = 100;
    SET use_query_cache = 0, query_cache_tag = '$tag', query_cache_min_query_runs = 0, query_cache_min_query_duration = 0;

    -- An enclosing profile and the equivalent explicit settings should share one entry.
    SELECT * FROM (SELECT * FROM ($subquery) SETTINGS profile = '$profile');
    SELECT * FROM (SELECT * FROM ($subquery) SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break');
    SELECT count() FROM system.query_cache WHERE tag = '$tag' AND is_subquery;

    -- Check the keys for inherited timeouts without waiting for a timeout to fire.
    $union_query SETTINGS max_execution_time = 30, timeout_overflow_mode = 'break';
    $union_query SETTINGS max_execution_time = 60, timeout_overflow_mode = 'break';
    $union_query SETTINGS max_execution_time = 30, timeout_overflow_mode = 'throw';
    SELECT count() FROM system.query_cache WHERE tag = '$tag' AND is_subquery AND query ILIKE '%UNION ALL%';

    -- The cache writer has already received a block when the second block throws.
    SELECT number, throwIf(number = 150) FROM numbers(1000)
    SETTINGS use_query_cache = 1 FORMAT Null; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
    SELECT count() FROM system.query_cache WHERE tag = '$tag' AND NOT is_subquery;

    -- A successful result limit can be cached. Only the first block reaches the client.
    SELECT number FROM numbers(10) SETTINGS use_query_cache = 1, max_block_size = 2, max_result_rows = 1, result_overflow_mode = 'break';
    SELECT count() FROM system.query_cache WHERE tag = '$tag' AND NOT is_subquery;
    SELECT number FROM numbers(10) SETTINGS use_query_cache = 1, max_block_size = 2, max_result_rows = 1, result_overflow_mode = 'break';
"
