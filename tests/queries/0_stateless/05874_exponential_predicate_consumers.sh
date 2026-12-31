#!/usr/bin/env bash
# Nested subqueries that double a column give a filter DAG with few nodes but 2^depth paths: every planner
# consumer of such a filter (names, index analysis, PREWHERE, JIT, lazy execution, JOIN push-down) must stay linear.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# chain LEVELS STEPS SEED PASS FROM [COMBINE]: LEVELS nested subqueries over FROM; each one combines (COMBINE with
# both @ replaced, default '@ + @') the previous level's last column with itself STEPS times (a<level>_<step>) and
# passes the PASS columns through.
chain() {
    local levels=$1 steps=$2 prev=$3 pass=$4 query=$5 combine=${6:-@ + @} projection
    for i in $(seq 1 "$levels"); do
        projection="${combine//@/$prev} AS a${i}_1"
        for j in $(seq 2 "$steps"); do
            projection="$projection, ${combine//@/a${i}_$((j - 1))} AS a${i}_$j"
        done
        query="(SELECT $projection$pass FROM $query)"
        prev="a${i}_$steps"
    done
    echo "$query"
}

run() {
    ${CLICKHOUSE_CLIENT} --query "$1 SETTINGS max_memory_usage = 200000000${2:-}"
}

# 24 doublings: on a consumer walking paths these run out of memory.
numbers_chain=$(chain 4 6 val '' '(SELECT number - 1 AS val FROM numbers(1, 1))')
run "SELECT count() FROM $numbers_chain WHERE a4_6 <= 0"
run "SELECT count() FROM $numbers_chain WHERE a4_6 <= 0" ', query_plan_merge_expressions = 0'
run "SELECT count() FROM $numbers_chain WHERE a4_6 <= 0" ', compile_expressions = 1, min_count_to_compile_expression = 0'
run "SELECT count() FROM $(chain 4 6 val '' '(SELECT number - 1 AS val FROM numbers(1, 1))' '@ = @') WHERE a4_6"
run "SELECT count() FROM $(chain 4 6 val '' '(SELECT toNullable(number) AS val FROM numbers(1))' 'coalesce(@, @)') WHERE a4_6 = 0"
run "SELECT count() FROM $(chain 4 6 val '' '(SELECT toNullable(number) AS val FROM numbers(1))' 'ifNull(@, @)') WHERE a4_6 = 0"
run "SELECT count() FROM $(chain 4 6 val '' '(SELECT ifNull(number, 0) AS val FROM numbers(1))') WHERE a4_6 = 0"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_pad (val UInt64, pad String) ENGINE = MergeTree ORDER BY tuple()"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_pad VALUES (0, 'x')"
run "SELECT count(), max(pad) FROM $(chain 4 6 val ', pad' t_pad) WHERE a4_6 = 0"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_marks (val UInt64, pad String) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_marks SELECT 0, 'x' FROM numbers(100)"
run "SELECT count(), max(pad) FROM $(chain 4 6 val ', v, pad' '(SELECT val, val AS v, pad FROM t_marks)') WHERE v < 5 AND a4_6 = 0"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_final (k UInt64, val UInt64) ENGINE = ReplacingMergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_final VALUES (0, 0)"
run "SELECT count() FROM $(chain 4 6 k ', val' 't_final FINAL') WHERE a4_6 = 0"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_skip (val UInt64, s String,
    INDEX i_bloom val TYPE bloom_filter GRANULARITY 1, INDEX i_set val TYPE set(0) GRANULARITY 1,
    INDEX i_ngram s TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1, INDEX i_token s TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text s TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = MergeTree ORDER BY tuple()"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_skip VALUES (0, '0')"
run "SELECT count() FROM $(chain 4 6 val '' t_skip) WHERE a4_6 = 0 AND toString(a4_6) = '0'"

run "SELECT count() FROM $(chain 4 6 val ', n' '(SELECT number AS n, number - 1 AS val FROM numbers(1, 1))') WHERE n < 0 OR a4_6 <= 0"

run "SELECT count() FROM $(chain 4 6 a0 '' '(SELECT l.x AS a0 FROM (SELECT number AS x FROM numbers(1)) AS l INNER JOIN (SELECT number AS y FROM numbers(1)) AS r ON l.x = r.y)') WHERE a4_6 <= 0"

join_chain=$(chain 4 6 r.val '' '(SELECT number AS id, number - 1 AS val FROM numbers(1, 1)) AS r LEFT JOIN (SELECT number AS id FROM numbers(2)) AS l ON l.id = r.id')
run "SELECT count() FROM $join_chain AS g INNER JOIN (SELECT 0 AS val) AS k ON g.a4_6 = k.val AND g.a4_6 <= k.val"

# Alternating OR / AND under NOT: De Morgan rebuilds the name of every level, which holds all the levels below it.
# Long names come from many comparisons, not from many levels: a TSan build allows only 1/20 of the stack.
disjuncts="a2_6 > 0"
conjuncts="a2_6 > 100"
for i in $(seq 1 23); do
    disjuncts="$disjuncts OR a2_6 > $i"
    conjuncts="$conjuncts AND a2_6 > $((100 + i))"
done
nested="a2_6 > 0"
for _ in $(seq 1 15); do
    nested="$disjuncts OR ($conjuncts AND ($nested))"
done
run "SELECT count() FROM $(chain 2 6 val '' t_final) WHERE NOT ($nested)"
# The same for the masks that the `set` index builds.
run "SELECT count() FROM $(chain 2 6 val '' t_skip) WHERE NOT ($nested)"

# Index analysis moves each of these calls to the constants of IN and names the new set.
run "SELECT count() FROM $(chain 5 6 a2_6 '' "$(chain 2 6 val '' t_final)" 'bitXor(bitNot(@), 1)') WHERE a5_6 IN (0, 1)"

# A stored name has no size limit: a JSON path of 66000 bytes still uses the index.
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_json (json JSON, INDEX i_paths JSONAllPaths(json) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS replace_long_file_name_to_hash = 1"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_json SELECT '{\"' || repeat('p', 66000) || '\": 1}'"
run "SELECT count() FROM t_json WHERE json.$(printf 'p%.0s' $(seq 1 66000)) = 1" ", force_data_skipping_indices = 'i_paths'"

# A string grows without checking the memory limit, so a query can finish above it: check each query's peak too.
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.query_log WHERE current_database = currentDatabase() AND event_date >= yesterday()
    AND type = 'QueryFinish' AND query LIKE '%max_memory_usage = 200000000%' AND memory_usage > 200000000"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_pad"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_marks"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_final"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_skip"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_json"
