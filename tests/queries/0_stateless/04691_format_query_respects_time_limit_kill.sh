#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs enough rows of moderate SQL text that an unpatched parse loop outlives the KILL.

# Companion to 04691_format_query_respects_time_limit.sql, which covers the `max_execution_time` half of
# the contract. KILL takes a different path (`is_killed` plus `throwProperExceptionIfNeeded`) than the
# timeout (`ExecutionSpeedLimits::checkTimeLimit`), so timeout coverage does not cover it: before the fix
# a `KILL QUERY ... SYNC` on one of these queries waited about 21 s for the block to run out.

set -e

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

QUERY_ID="04691_kill_${CLICKHOUSE_DATABASE}"
SAMPLE_ID="04691_kill_sample_${CLICKHOUSE_DATABASE}"
KILLER_ID="04691_killer_${CLICKHOUSE_DATABASE}"

# The rows carry a trailing comment for the reason the `.sql` companion gives: the poll is throttled on
# input bytes while a row's parse cost is per AST node, so a KILL can go unobserved for one stride of
# 65536 bytes, that is 26.6 of these rows.
ROW="'SELECT ' || toString(number) || ' WHERE x=0' || repeat(' OR (y = 1)', 40) || ' -- ' || repeat('c', 2000)"

# 30 rows, a little more than one stride, formatted at this run's speed. The bound below is in these
# units because a loaded MSan build formats these rows hundreds of times slower than a release build.
$CLICKHOUSE_CLIENT --query_id "$SAMPLE_ID" --max_execution_time 0 -q "
    SELECT sum(length(formatQuery($ROW)))
    FROM numbers(30) FORMAT Null SETTINGS max_block_size = 200000, max_threads = 1
"

# No max_execution_time, so only the KILL can stop this. max_block_size / max_threads are pinned because
# the test runner randomizes both, and a small block would let an unpatched server finish its
# uninterruptible unit quickly enough to stay under the bound asserted below.
$CLICKHOUSE_CLIENT --query_id "$QUERY_ID" --max_execution_time 0 -q "
    SELECT sum(length(formatQuery($ROW)))
    FROM numbers(100000) FORMAT Null SETTINGS max_block_size = 200000, max_threads = 1
" &>/dev/null &

# Readiness waits for the source to have read all rows, so only the `formatQuery` row loop is left: a
# kill that lands earlier, while the query is planned or before its executor is attached, returns
# promptly even unfixed. Bounded by wall clock rather than an iteration count.
running=0
deadline=$((SECONDS + 60))
while [ "$SECONDS" -lt "$deadline" ]; do
    if [ "$($CLICKHOUSE_CLIENT -q "SELECT max(read_rows) >= 100000 FROM system.processes WHERE query_id = '$QUERY_ID'")" == "1" ]; then
        running=1
        break
    fi
    sleep 0.2
done

# Without this the test could pass blind: a KILL that matches nothing is a silent no-op that returns
# immediately, so the latency bound below would report success having killed no query at all.
if [ "$running" != "1" ]; then
    echo "query never reached the row loop"
    wait || true
    exit 0
fi

killed=$($CLICKHOUSE_CLIENT --query_id "$KILLER_ID" -q "KILL QUERY WHERE query_id = '$QUERY_ID' SYNC" 2>/dev/null \
    | wc -l)

# The row count guards the same way as the wait above: KILL must report having acted on exactly one query.
# With the check, KILL waits for at most one stride; without it, for the rest of the 100000-row block, over
# 3000 samples. The bound is 3 s plus fifty samples, i.e. 1500 rows: on a loaded sanitizer build the killed
# query can take over 20 samples to stop. Both durations are measured by the server, so client startup does
# not count.
if [ "$killed" != "1" ]; then
    echo "KILL reported $killed killed queries, expected 1"
else
    read -r kills samples kill_ms sample_ms <<< "$($CLICKHOUSE_CLIENT --max_execution_time 0 -q "
        SYSTEM FLUSH LOGS query_log;
        SELECT countIf(query_id = '$KILLER_ID'), countIf(query_id = '$SAMPLE_ID'),
               sumIf(query_duration_ms, query_id = '$KILLER_ID'), sumIf(query_duration_ms, query_id = '$SAMPLE_ID')
        FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
            AND query_id IN ('$KILLER_ID', '$SAMPLE_ID')
    ")"
    if [ "$kills" != "1" ] || [ "$samples" != "1" ]; then
        echo "query_log has $kills KILL and $samples sample rows, expected 1 each"
    elif [ "$kill_ms" -lt $((3000 + 50 * sample_ms)) ]; then
        echo "killed promptly"
    else
        echo "KILL took ${kill_ms} ms, expected under $((3000 + 50 * sample_ms)) ms"
    fi
fi

# The killed query's client exits non-zero, which is the expected outcome here.
wait || true
