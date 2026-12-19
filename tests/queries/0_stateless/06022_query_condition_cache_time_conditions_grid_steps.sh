#!/usr/bin/env bash
# Tags: no-random-detach
# Tag no-random-detach: the second queries expect hits on query condition cache entries the first ones wrote, and a
#   reattached table starts with an empty cache

# Tests which time grid step the query condition cache rounds the folded current-time constant of a
# condition like `WHERE time >= now() - INTERVAL 1 MINUTE` onto (setting
# `use_query_condition_cache_for_time_conditions`, issue #115504). Per the section "Conditions
# involving the current time" of docs/concepts/features/performance/caches/query-condition-cache.mdx
# and the description of `query_condition_cache_time_condition_grid_factor` in src/Core/Settings.cpp,
# the step is the distance between the constant and the current time times that factor, floored onto
# a ladder of steps that divide a day and clamped to between one second and one day; the constant is
# rounded down when the cache is read and up when it is written.
#
# Each scenario pins one step S through the distance of its constant and then observes that step
# itself, as cache reuse between two different constants. The priming query uses a constant G that
# is aligned to S; the near probe uses G + D with 0 < D < S, that is the same grid cell but a
# different constant. The near probe can only reuse the primed entry if the read side floors G + D
# back to exactly G, so it hits if and only if the step really is S: D is larger than the next finer
# ladder step and not a multiple of it, so any finer grid (for instance the one-second grid that a
# tiny factor asks for) derives a different condition and gives no hit, and so do a swapped rounding
# direction and, in general, a coarser grid, because G is not a point of the coarser grids. The far
# probe uses G + S + D, one cell further, and must not hit: that pins where the grid boundary lies.
#
# Every attempt works on a table of its own, so no entry of another scenario, another attempt or
# another test can be reused and the instance-wide cache never has to be dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `enable_parallel_replicas = 0`: the query condition cache is populated per replica.
settings="use_query_condition_cache = 1, use_query_condition_cache_for_time_conditions = 1,
    query_condition_cache_time_condition_grid_factor = 1.0, optimize_move_to_prewhere = 1,
    enable_parallel_replicas = 0"

# The fixture is one part mixing 'old' rows, which none of the conditions matches, with 'recent'
# rows, which all of them match. The old rows fill six whole granules of their own, so they can only
# be excluded granule-wise - which is what the query condition cache provides. The recent rows are
# an hour ahead of the insert, so which rows match does not depend on how long the test takes.
# `min_bytes_for_wide_part` is pinned because the setting randomizer forces wide parts: a wide part
# of this size records no granule exclusion at all (see the gate evidence of this test), which has
# nothing to do with the rounding under test.
# Each query sums x over the matching rows: all three must see all 640 recent rows, whatever the
# rounding does. Prints the three sums, then the two hit flags.
function attempt()
{
    local name="$1" g="" d="$3" s="$4" tag="$5" counts=""
    # G depends on the current time, so a query evaluating it after a grid point would get the next cell's G.
    # It is evaluated once per attempt; `least(now(), G)` equals G and is still a current-time constant.
    g="least(now('UTC'), toDateTime($(${CLICKHOUSE_CLIENT} --query "SELECT toUnixTimestamp($2)"), 'UTC'))"
    counts=$(${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${tag} (time DateTime('UTC'), x UInt64) ENGINE = MergeTree ORDER BY x
            SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 64,
                min_bytes_for_wide_part = 10000000000;
        INSERT INTO ${tag}
        SELECT if(number < 384, toDateTime('2000-01-01 00:00:00', 'UTC'), now('UTC') + INTERVAL 1 HOUR), number
        FROM numbers(1024)
        SETTINGS max_insert_threads = 1, max_block_size = 1024, min_insert_block_size_rows = 1024,
            min_insert_block_size_bytes = 0;
        SELECT '${name} prime', sum(x) FROM ${tag} WHERE time >= ${g} SETTINGS ${settings};
        SELECT '${name} far probe', sum(x) FROM ${tag}
        WHERE time >= ${g} + INTERVAL ${s} SECOND + INTERVAL ${d} SECOND
            SETTINGS ${settings}, log_comment = 'far ${tag}';
        SELECT '${name} near probe', sum(x) FROM ${tag} WHERE time >= ${g} + INTERVAL ${d} SECOND
            SETTINGS ${settings}, log_comment = 'near ${tag}';
        DROP TABLE ${tag};
        SYSTEM FLUSH LOGS query_log;")
    echo "${counts}"
    # The near probe must reuse an entry and thereby skip marks; the far probe must find nothing.
    ${CLICKHOUSE_CLIENT} --query "
        SELECT countIf(log_comment = 'near ${tag}'
                   AND ProfileEvents['QueryConditionCacheHits'] > 0
                   AND toInt32(ProfileEvents['SelectedMarks']) < toInt32(ProfileEvents['SelectedMarksTotal'])),
               countIf(log_comment = 'far ${tag}' AND ProfileEvents['QueryConditionCacheHits'] > 0)
        FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
            AND current_database = currentDatabase() AND log_comment IN ('near ${tag}', 'far ${tag}')"
}

function scenario()
{
    local name="$1" out="" verdict=""
    # G is fixed per attempt, but its distance to the current time grows while the attempt runs and
    # can reach the next ladder step (step_21600s starts up to a day away); such an attempt is retried.
    for i in 1 2 3 4 5; do
        out=$(attempt "$name" "$2" "$3" "$4" "t_${CLICKHOUSE_DATABASE}_${name}_$i")
        verdict=$(echo "${out}" | tail -n 1)
        if [ "${verdict}" == "$(printf '1\t0')" ]; then
            break
        fi
    done
    echo "${out}" | head -n -1
    echo "${name} near probe hit, far probe hit: ${verdict}"
}

# Step 10 s: the constant is 30 to 40 seconds old. The only finer ladder step is one second, which
# any D > 0 crosses, so D = 3 s suffices here.
scenario "step_10s" "toStartOfInterval(now('UTC'), INTERVAL 10 SECOND) - INTERVAL 30 SECOND" 3 10
# Step 60 s: the constant is 3 to 4 minutes old. D = 17 s crosses the 10 s grid point at G + 10 s.
scenario "step_60s" "toStartOfMinute(now('UTC')) - INTERVAL 3 MINUTE" 17 60
# Step 600 s: the constant is 30 to 40 minutes old. D = 137 s crosses the 60 s point at G + 120 s.
scenario "step_600s" "toStartOfInterval(now('UTC'), INTERVAL 10 MINUTE) - INTERVAL 30 MINUTE" 137 600
# Step 21600 s: the constant is 18 to 24 hours old. D = 5000 s crosses the 3600 s point at G + 1 h.
scenario "step_21600s" "toStartOfInterval(now('UTC'), INTERVAL 6 HOUR) - INTERVAL 18 HOUR" 5000 21600
