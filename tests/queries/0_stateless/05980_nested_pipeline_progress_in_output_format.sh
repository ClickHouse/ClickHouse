#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE big (n UInt64) ENGINE = MergeTree ORDER BY n AS SELECT number FROM numbers(100000);
    CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n;

    CREATE TABLE mv_src (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE mv_dst (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv TO mv_dst AS
        WITH RECURSIVE r AS (SELECT n FROM mv_src UNION ALL SELECT n + 1 FROM r WHERE n < 3)
        SELECT n FROM r
        SETTINGS enable_analyzer = 1;
    -- These run their own INSERT into mv_src.
    CREATE TABLE mv_alias ENGINE = Alias('mv_src');
    CREATE TABLE mv_distributed AS mv_src ENGINE = Distributed(test_shard_localhost, currentDatabase(), mv_src);
"

HEADERS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
BODY="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.body"
trap 'rm -f "$HEADERS" "$BODY"' EXIT

COUNTERS='{read: (.read_rows // 0 | tonumber), written: (.written_rows // 0 | tonumber)}'

# The progress the output format reports must match `X-ClickHouse-Summary`, which `http_wait_end_of_query` makes
# final. The exact counts depend on the join order and the randomized settings, so only minimums are checked.
check_progress()
{
    local name=$1 format=$2 params=$3 query=$4 min_read=$5 min_written=$6
    local summary reported

    ${CLICKHOUSE_CURL} -sS -D "$HEADERS" -o "$BODY" "${CLICKHOUSE_URL}&http_wait_end_of_query=1&${params}" -d "$query"

    summary=$(sed -n 's/^X-ClickHouse-Summary: //p' "$HEADERS" | jq -c "$COUNTERS")
    if [ "$format" = "framed" ]; then
        reported=$(jq -cs "map(select(.packet == \"progress\").progress) | last | $COUNTERS" "$BODY")
    else
        reported=$(jq -c ".statistics | {read_rows: .rows_read} | $COUNTERS" "$BODY")
    fi

    echo "$name: $(jq -n --argjson summary "$summary" --argjson reported "$reported" \
        "\$reported == \$summary and \$summary.read >= $min_read and \$summary.written >= $min_written")"
    [ "$reported" = "$summary" ] || echo "$name: reported $reported, summary $summary" >&2
}

FRAMED="framing_output_format=JSONEachPacketString"
ASYNC_INSERT_SELECT="async_insert=1&wait_for_async_insert=1&async_insert_select_as_async_insert=1&optimize_trivial_insert_select=0&max_threads=1"

RECURSIVE_CTE="
    WITH RECURSIVE r AS (
        SELECT toUInt64(0) AS i
        UNION ALL
        SELECT r.i + 1 FROM r, (SELECT sum(n + 1) AS s FROM big) AS b
        WHERE r.i < 5 AND b.s > 0)
    SELECT count() FROM r
    SETTINGS enable_analyzer = 1, optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0"

# The recursive steps read the whole `big` at least once in any join order.
check_progress "recursive CTE, FORMAT JSON" json "" "${RECURSIVE_CTE} FORMAT JSON" 100000 0
check_progress "recursive CTE, framed" framed "${FRAMED}" "${RECURSIVE_CTE} FORMAT JSONEachRow" 100000 0

# The INSERT reads one row, the recursive steps in the view read the rest.
check_progress "recursive CTE in a materialized view" framed "${FRAMED}&async_insert=0" \
    "INSERT INTO mv_src SELECT toUInt64(0)" 2 5
check_progress "the same through Alias" framed "${FRAMED}&async_insert=0" \
    "INSERT INTO mv_alias SELECT toUInt64(0)" 2 5
check_progress "the same through Distributed" framed \
    "${FRAMED}&async_insert=0&distributed_foreground_insert=1&prefer_localhost_replica=1" \
    "INSERT INTO mv_distributed SELECT toUInt64(0)" 2 5

# These make progress before the output format exists. A temporary table is created locally also in a `Replicated` database.
check_progress "CREATE TABLE AS SELECT" framed "${FRAMED}" \
    "CREATE TEMPORARY TABLE created (n UInt64) ENGINE = Memory AS SELECT number FROM numbers(10)" 10 10
check_progress "EXECUTE AS with a scalar subquery" json "" \
    "EXECUTE AS default SELECT (SELECT sum(number) FROM numbers(10)) FORMAT JSON" 11 0

check_progress "sync INSERT SELECT" framed "${FRAMED}&async_insert=0" \
    "INSERT INTO dst SELECT n FROM big" 100000 100000
check_progress "async INSERT SELECT" framed "${FRAMED}&${ASYNC_INSERT_SELECT}&max_block_size=1000" \
    "INSERT INTO dst SELECT number FROM numbers(10)" 10 10
check_progress "async INSERT SELECT with fallback" framed "${FRAMED}&${ASYNC_INSERT_SELECT}&max_block_size=4" \
    "INSERT INTO dst SELECT number FROM numbers(32)" 32 32
check_progress "async INSERT VALUES" framed "${FRAMED}&async_insert=1&wait_for_async_insert=1" \
    "INSERT INTO dst VALUES (1), (2), (3)" 3 3
