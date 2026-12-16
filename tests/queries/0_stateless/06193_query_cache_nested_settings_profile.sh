#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A query nested in a cached query can select a settings profile. The overflow mode check must use the settings
# that the profile resolves to.
safe="profile_06193_safe_${CLICKHOUSE_DATABASE}"
unsafe="profile_06193_break_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP SETTINGS PROFILE IF EXISTS $safe;
    DROP SETTINGS PROFILE IF EXISTS $unsafe;
    CREATE SETTINGS PROFILE $safe SETTINGS max_block_size = 100;
    CREATE SETTINGS PROFILE $unsafe SETTINGS read_overflow_mode = 'break';
"

$CLICKHOUSE_CLIENT --query "
    SET enable_analyzer = 1, parallel_replicas_plan_based = 0;

    SELECT * FROM
    (
        SELECT sum(number) FROM (SELECT number FROM numbers(1000) SETTINGS profile = '$safe')
        SETTINGS use_query_cache = 1, query_cache_tag = '$CLICKHOUSE_DATABASE'
    );

    SELECT sum(number) FROM (SELECT number FROM numbers(1000) SETTINGS profile = '$safe')
    SETTINGS use_query_cache = 1, query_cache_tag = '$CLICKHOUSE_DATABASE';

    SELECT * FROM
    (
        SELECT sum(number) FROM (SELECT number FROM numbers(1000) SETTINGS profile = '$unsafe')
        SETTINGS use_query_cache = 1
    ); -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }

    SELECT sum(number) FROM (SELECT number FROM numbers(1000) SETTINGS profile = '$unsafe')
    SETTINGS use_query_cache = 1; -- { serverError QUERY_CACHE_USED_WITH_NON_THROW_OVERFLOW_MODE }
"

$CLICKHOUSE_CLIENT --query "
    DROP SETTINGS PROFILE $safe;
    DROP SETTINGS PROFILE $unsafe;
"
