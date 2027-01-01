#!/usr/bin/env bash
# Tags: no-shared-catalog
# no-shared-catalog: STOP MERGES will only stop them on the current replica, the second one will
# continue to merge and can materialize the mutation this test needs to stay pending

# Every constant of these expressions is folded from the previous one. An on-fly read follows such a chain
# without recursion, and visits a constant that is used twice only once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

long_chain=$(seq 1 15000 | awk '{ printf ", (a%d + 1 AS a%d)", $1 - 1, $1 }')
shared_chain=$(seq 1 40 | awk '{ printf ", (bitXor(s%d, s%d) + 1 AS s%d)", $1 - 1, $1 - 1, $1 }')

$CLICKHOUSE_CLIENT --max_query_size 10000000 --max_ast_elements 1000000 --max_expanded_ast_elements 18446744073709551615 <<EOF
CREATE TABLE t (b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t VALUES (0, 0, 0);
SYSTEM STOP MERGES t;

SET mutations_sync = 0, alter_sync = 0, apply_mutations_on_fly = 1;
ALTER TABLE t UPDATE c = 100000 WHERE 1;
ALTER TABLE t UPDATE b = tuple((0 AS a0)${long_chain}).15001 + c WHERE 1;
ALTER TABLE t UPDATE d = tuple((0 AS s0)${shared_chain}).41 + c WHERE 1;
SELECT b FROM t;
SELECT d FROM t;

DROP TABLE t;
EOF
