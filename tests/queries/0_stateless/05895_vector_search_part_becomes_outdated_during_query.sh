#!/usr/bin/env bash
# Tags: no-fasttest, long
# no-fasttest: the vector similarity index is not compiled into the Fast test build.

# Mini-stress test: run vector searches and (forced) merges in parallel.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 16384 rows, 64 rows per index granule. Every part has 256 index granules, so searches read 256 indexes and a merge is likely to finish in between.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tab
    (
        id Int32,
        vec Array(Float32),
        INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2, 'f32', 16, 128) GRANULARITY 1
    )
    ENGINE = MergeTree
    ORDER BY id
    SETTINGS index_granularity = 64, index_granularity_bytes = 10485760;

    INSERT INTO tab SELECT number, [toFloat32(number), 0] FROM numbers(16384);
"

DURATION=10

function search_loop()
{
    local end=$((SECONDS + DURATION))
    while [ $SECONDS -lt $end ]; do
        # The row with id=3000 has distance 0. Every search must return it (though it's actually probabilistic).
        # On 26.3 the search without rescoring is wrong for parts with several index granules (#105591 is not backported).
        $CLICKHOUSE_CLIENT --use_query_cache 0 --query_plan_try_use_vector_search 1 --vector_search_with_rescoring 1 \
                           --query "SELECT id FROM tab ORDER BY L2Distance(vec, [3000., 0]) LIMIT 1"
    done
}

function merge_loop()
{
    local end=$((SECONDS + DURATION))
    while [ $SECONDS -lt $end ]; do
        $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE tab FINAL"
    done
}

merge_loop &

{
    for _ in {1..16}; do
        search_loop &
    done
    wait
} | sort -u

wait

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
