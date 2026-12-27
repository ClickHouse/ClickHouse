#!/usr/bin/env bash
# Tags: no-parallel-replicas
# Random settings limits: index_granularity=(8192, 8192); index_granularity_bytes=(10485760, None)
# Granules of 8192 rows: the index skips a granule with no row of the 101 phrases, and the two queries would read different rows.

# The direct read of a text index evaluates the original predicate for each virtual column that falls back,
# and must not keep the results of all these columns in memory at the same time.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A wide part: with a compact part, the sizes checked below depend on the index granularity.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS tab;
    CREATE TABLE tab
    (
        id UInt64,
        body String,
        INDEX idx body TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
    )
    ENGINE = MergeTree
    ORDER BY id
    SETTINGS text_index_posting_list_codec = 'bitpacking', min_bytes_for_wide_part = 0;
    INSERT INTO tab SELECT number, concat('w', char(97 + number % 26), ' v', char(97 + intDiv(number, 26) % 26)) FROM numbers(100000);
"

letters=(a b c d e f g h i j k l m n o p q r s t u v w x y z)

# N + 1 distinct phrases, each matching about 150 rows.
predicates()
{
    local n=$1 i where="hasPhrase(body, 'wa va')"
    for ((i = 1; i <= n; ++i)); do
        where+=" OR hasPhrase(body, 'w${letters[i % 26]} v${letters[(i / 26) % 26]}')"
    done
    echo "$where"
}

# `text_index_hint_max_selectivity = 0` makes every phrase column fall back to the evaluation of `hasPhrase`.
# The fallback counter is per reader, and the prefetched read pool of a remote disk can create a reader per task.
settings="text_index_hint_max_selectivity = 0, use_skip_indexes = 1, use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1, use_query_condition_cache = 0, max_threads = 1, max_block_size = 65000,
    allow_prefetched_read_pool_for_remote_filesystem = 0"

for n in 100 300; do
    where=$(predicates $n)
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_fallback_$n" -q "SELECT count() FROM tab WHERE $where SETTINGS $settings"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM tab WHERE $where SETTINGS use_skip_indexes = 0"
done

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The peak memory grows with the number of fallback columns by the size of their output columns (64 KiB each),
# plus the size of their evaluated results if all of them are kept (64 KiB more each).
$CLICKHOUSE_CLIENT -q "
    SELECT fallbacks_100, fallbacks_300, if(bytes_per_column < 118000, 'ok', toString(bytes_per_column))
    FROM
    (
        SELECT
            maxIf(ProfileEvents['TextIndexPhraseFallbacks'], query_id = '${CLICKHOUSE_DATABASE}_fallback_100') AS fallbacks_100,
            maxIf(ProfileEvents['TextIndexPhraseFallbacks'], query_id = '${CLICKHOUSE_DATABASE}_fallback_300') AS fallbacks_300,
            (maxIf(memory_usage, query_id = '${CLICKHOUSE_DATABASE}_fallback_300')
                - maxIf(memory_usage, query_id = '${CLICKHOUSE_DATABASE}_fallback_100')) / 200 AS bytes_per_column
        FROM system.query_log
        WHERE current_database = currentDatabase()
            AND event_date >= yesterday()
            AND type = 'QueryFinish'
            AND query_id IN ('${CLICKHOUSE_DATABASE}_fallback_100', '${CLICKHOUSE_DATABASE}_fallback_300')
    )
"

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
