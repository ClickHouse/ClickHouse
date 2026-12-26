#!/usr/bin/env bash
# DPhyp builds one hyperedge per join predicate and, for relation pairs that only a column
# equivalence class connects, one synthetic hyperedge (buildHyperedges in
# src/Processors/QueryPlan/Optimizations/joinOrderDPHyp.cpp). Only a pair that a hyperedge
# connects can be joined, so the hyperedge set decides which join trees DPhyp may enumerate.
# Per the documentation of `query_plan_optimize_join_order_algorithm`
# (docs/en/reference/settings/session-settings/query-plan.mdx) `dphyp` "explores the same
# search space as `dpsize`", so the join result never changes; what the classification of a
# conjunct changes is the chosen join tree, which EXPLAIN prints as one `left[rows] JOIN
# right[rows]` line per join, plus the conjuncts that stayed a residual filter instead of
# becoming a join edge.
#
# `dphyp` is the only enabled algorithm, with no `greedy` fallback: if DPhyp finds no plan
# the query fails with EXPERIMENTAL_FEATURE_ERROR instead of silently reordering elsewhere,
# so every tree below is a plan that DPhyp itself enumerated. dphyp_r is the smallest table, so the cost model joins it first whenever it may:
# the `control` case shows that preferred tree `l JOIN (m JOIN r)`. Every other case changes
# only the shape of one conjunct, and the asserted tree shows how it was classified.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Query-level SETTINGS, not SET: the CI setting randomizer passes its values as per-query
# settings, and those override a session-level SET. The statistics settings are pinned
# because without loaded statistics there is no cost model and no join reordering at all.
S="SETTINGS
    query_plan_optimize_join_order_algorithm = 'dphyp',
    query_plan_optimize_join_order_limit = 10,
    query_plan_optimize_join_order_randomize = 0,
    query_plan_join_swap_table = 'auto',
    query_plan_merge_filters = 1,
    query_plan_merge_filter_into_join_condition = 1,
    query_plan_remove_unused_joins = 1,
    query_plan_read_in_order_through_join = 1,
    query_plan_join_shard_by_pk_ranges = 1,
    use_join_disjunctions_push_down = 1,
    use_hash_table_stats_for_join_reordering = 0,
    use_statistics = 1,
    min_marks_per_part_to_load_statistics = 1,
    enable_join_transitive_predicates = 1,
    enable_join_runtime_filters = 0,
    enable_join_runtime_filters_index_analysis = 0,
    enable_parallel_replicas = 0"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dphyp_l (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
        SETTINGS auto_statistics_types = 'uniq_v2';
    CREATE TABLE dphyp_m (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
        SETTINGS auto_statistics_types = 'uniq_v2';
    CREATE TABLE dphyp_r (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
        SETTINGS auto_statistics_types = 'uniq_v2';
    CREATE TABLE dphyp_d (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
        SETTINGS auto_statistics_types = 'uniq_v2';
    INSERT INTO dphyp_l SELECT number, number FROM numbers(1000)
        SETTINGS materialize_statistics_on_insert = 1;
    INSERT INTO dphyp_m SELECT number, number FROM numbers(1000)
        SETTINGS materialize_statistics_on_insert = 1;
    INSERT INTO dphyp_r SELECT number, number FROM numbers(200)
        SETTINGS materialize_statistics_on_insert = 1;
    INSERT INTO dphyp_d SELECT number % 200, number FROM numbers(10000)
        SETTINGS materialize_statistics_on_insert = 1;"

# The first five cases each match the keys 0..199 of dphyp_r, so they join 200 rows and
# sum(l.a + m.b + r.a) is 3 * (0 + ... + 199) = 59700. The table sizes are chosen so that
# the cost of every tree is far from a tie: a cross product of dphyp_m with dphyp_r costs
# 200 * 1000 rows, far more than the equi join of dphyp_l with dphyp_m.
run()
{
    $CLICKHOUSE_CLIENT -q "SELECT '$1', count(), sum($3) FROM $2 $S$4"
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1', p FROM (
            SELECT replaceRegexpOne(explain, '^[^a-zA-Z(]+', '') AS p
            FROM (EXPLAIN SELECT count(), sum($3) FROM $2 $S$4)
        ) WHERE match(p, '^[a-z_]+\[[0-9]+\]') OR p LIKE 'Filter column: %'"
}
E='l.a + m.b + r.a'

# Every pair is connected by a plain equi hyperedge, so the smallest table is joined first.
run 'control' "dphyp_l AS l JOIN dphyp_m AS m ON l.a = m.a JOIN dphyp_r AS r ON r.a = m.a" "$E"

# The conjunct is not a binary comparison, so both endpoints of its hyperedge become its
# whole source set {m, r}: no equality is exposed for that pair, the conjunct stays a
# residual filter, and joining dphyp_r first stops being the cheapest tree.
run 'non-binary' \
    "dphyp_l AS l JOIN dphyp_m AS m ON l.a = m.a JOIN dphyp_r AS r ON greatest(m.b = r.b, m.a = r.a)" "$E"

# The right side of the second conjunct reads no relation, so that endpoint stays empty and
# the conjunct contributes no hyperedge at all: it is printed as a residual filter, and the
# tree is the one the first conjunct alone allows.
run 'const-right' \
    "dphyp_l AS l JOIN dphyp_m AS m ON l.a = m.a
     JOIN dphyp_r AS r ON m.a = r.a AND greatest(m.b, r.b) >= materialize(0)" "$E"

# The same with the constant on the left, so the empty endpoint is the left one.
run 'const-left' \
    "dphyp_l AS l JOIN dphyp_m AS m ON l.a = m.a
     JOIN dphyp_r AS r ON m.a = r.a AND materialize(0) <= greatest(m.b, r.b)" "$E"

# The right side of the only predicate of dphyp_r spans two relations, so its hyperedge is
# not a relation pair and is not entered into the connectivity matrix: dphyp_r becomes
# reachable only from {l, m} together and must be joined last, against the cost preference
# the control case shows.
run 'two-sided' \
    "dphyp_l AS l JOIN dphyp_m AS m ON l.a = m.a JOIN dphyp_r AS r ON r.a = l.b + m.a - l.a" "$E"

# x.a, x.b, d.a and y.a land in one equivalence class, so the class names relation x twice.
# The pair (x, y) has no predicate of its own, and dphyp_d is 50 times larger than either of
# x and y, so the cheapest tree starts with the pair (x, y) -- a tree that DPhyp can only
# enumerate because the class adds the synthetic (x, y) hyperedge. The second run is the
# same query with the column equivalences switched off: there is then no synthetic edge,
# {x, y} is not a connected subgraph, and DPhyp has to put dphyp_d first instead.
Q='dphyp_r AS x, dphyp_d AS d, dphyp_r AS y WHERE x.a = d.a AND x.b = d.a AND d.a = y.a'
run 'equivalence' "$Q" 'x.a + d.b + y.a'
run 'no-equivalence' "$Q" 'x.a + d.b + y.a' ', enable_join_transitive_predicates = 0'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE dphyp_l; DROP TABLE dphyp_m; DROP TABLE dphyp_r; DROP TABLE dphyp_d;"
