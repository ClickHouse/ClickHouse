#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Five copies of one table joined on one key: all join orders cost the same, and the conditions between
# the copies that are not joined directly come from the column equivalence classes. The plan must be the
# same for every run of the query. Each run adds a constant of a different length (it has no effect on the
# plan), and a query of a different size runs before it: both change where the objects of the join graph
# are allocated, which made the join conditions differ from run to run when they followed hash order.
# The settings keep the join reordering, the swap of the join sides and the transitive conditions on:
# without them every join keeps its own condition and there is nothing to choose.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t SELECT number, number FROM numbers(1000);
"

for i in $(seq 1 40); do
    padding=$(printf '%*s' $((i * 37 % 400)) '' | tr ' ' x)
    echo "SELECT length(groupArray(toString(number))) FROM numbers($((i * 997 % 5000 + 1))) FORMAT Null;"
    echo "SELECT '---';"
    echo "EXPLAIN actions = 1, pretty = 0
        SELECT sum(a.v + b.v + c.v + d.v + e.v) + length('$padding') * 0
        FROM t AS a JOIN t AS b ON a.k = b.k JOIN t AS c ON a.k = c.k JOIN t AS d ON a.k = d.k JOIN t AS e ON a.k = e.k
        SETTINGS enable_analyzer = 1, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 10,
            query_plan_join_swap_table = 'auto', enable_join_transitive_predicates = 1;"
done | $CLICKHOUSE_CLIENT --multiquery | awk '
    /^---$/ { if (plan != "") plans[plan] = 1; plan = ""; next }
    /Clauses:/ { plan = plan $0 }
    END { if (plan != "") plans[plan] = 1; print "distinct plans:", length(plans) }'

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
