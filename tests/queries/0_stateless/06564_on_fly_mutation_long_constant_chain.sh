#!/usr/bin/env bash
# Tags: no-shared-catalog, no-sanitizers
# no-shared-catalog: STOP MERGES will only stop them on the current replica, the second one will
# continue to merge and can materialize the mutation this test needs to stay pending
# no-sanitizers: too slow there, and 05331 and 06564_on_fly_mutation_sql_function_by_name cover the same code

# Every constant of these expressions is folded from the previous one. An on-fly read follows such a chain
# without recursion, and visits a constant that is used twice only once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 12000 nested constants overflow the stack of a recursive walk.
# Nested calls are analyzed faster than the same number of aliases.
calls=$(printf 'abs(%.0s' {1..20})
brackets=$(printf ')%.0s' {1..20})
long_chain=$(seq 1 600 | awk -v calls="$calls" -v brackets="$brackets" '{ printf ", (%sa%d%s AS a%d)", calls, $1 - 1, brackets, $1 }')
shared_chain=$(seq 1 40 | awk '{ printf ", (bitXor(s%d, s%d) + 1 AS s%d)", $1 - 1, $1 - 1, $1 }')

# A parallel replica names a constant after the expression it was folded from,
# which takes quadratic time for the long chain.
$CLICKHOUSE_CLIENT --max_query_size 10000000 --max_ast_elements 1000000 --max_expanded_ast_elements 18446744073709551615 <<EOF
SET mutations_sync = 0, alter_sync = 0, apply_mutations_on_fly = 1, enable_parallel_replicas = 0;

CREATE TABLE t_long (b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_long VALUES (0, 0);
SYSTEM STOP MERGES t_long;
ALTER TABLE t_long UPDATE c = 100000 WHERE 1;
ALTER TABLE t_long UPDATE b = tuple((1 AS a0)${long_chain}).601 + c WHERE 1;
SELECT b FROM t_long;
DROP TABLE t_long;

CREATE TABLE t_shared (b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_shared VALUES (0, 0);
SYSTEM STOP MERGES t_shared;
ALTER TABLE t_shared UPDATE c = 100000 WHERE 1;
ALTER TABLE t_shared UPDATE b = tuple((0 AS s0)${shared_chain}).41 + c WHERE 1;
SELECT b FROM t_shared;
DROP TABLE t_shared;
EOF
