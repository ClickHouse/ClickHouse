#!/usr/bin/env bash
# A JOIN key over a chain of `x + x` aliases through nested subqueries is one DAG with 2^depth paths.
# Building the physical join must walk it once per node, not once per path.
# Join reordering puts the chain into the join of `r` with `k`, so the limit keeps reordering on for these 3 tables.
# Random settings limits: query_plan_optimize_join_order_limit=(3, None)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LEVELS=6
STEPS=6

projection() {
    local seed=$1 level=$2 p
    p="$seed + $seed AS a${level}_1"
    for j in $(seq 2 $STEPS); do
        p="$p, a${level}_$((j - 1)) + a${level}_$((j - 1)) AS a${level}_$j"
    done
    echo "$p"
}

query="SELECT $(projection 'r.val' 1) FROM (SELECT number AS id FROM numbers(2)) AS l"
query="$query LEFT JOIN (SELECT number AS id, moduloOrNull(number, 1) AS val FROM numbers(1, 1)) AS r ON l.id = r.id"
for i in $(seq 2 $LEVELS); do
    query="SELECT $(projection "a$((i - 1))_$STEPS" "$i") FROM ($query)"
done

# The server-side AST fuzzer turns this query into variants that reach other exponential walks.
${CLICKHOUSE_CLIENT} --ast_fuzzer_runs 0 --join_use_nulls 1 --enable_join_runtime_filters 0 \
    --query "SELECT count() FROM ($query) AS g INNER JOIN (SELECT 0 AS val) AS k ON g.a${LEVELS}_${STEPS} = k.val"
