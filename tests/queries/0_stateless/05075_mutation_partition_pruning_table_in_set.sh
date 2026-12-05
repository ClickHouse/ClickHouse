#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test checks `block_numbers.partition_id` in `system.mutations`, and the mutations of this engine are not bound to partitions
# no-replicated-database: the mutations must stay pending, but `SYSTEM STOP REPLICATION QUEUES` stops
# only the local replica, and executing `DELETE WHERE is_hit` on another one hits the `Not-ready Set`
# exception of https://github.com/ClickHouse/ClickHouse/issues/117276
# no-shared-merge-tree: `SYSTEM STOP REPLICATION QUEUES` does not keep the mutations of a `SharedMergeTree`
# pending, so `DELETE WHERE is_hit` executes and hits the same exception
#
# A `.sh` test, so the targeted AST fuzzer, which takes only `.sql` files, does not pick up its queries,
# and the server-side AST fuzzer is disabled with `ast_fuzzer_runs = 0`: fuzzed mutations over the
# `ALIAS ... IN t_prune_in_table_keys` column below hit the `Not-ready Set` exception of
# https://github.com/ClickHouse/ClickHouse/issues/117276 when they execute, and its fix
# https://github.com/ClickHouse/ClickHouse/pull/119664 is separate.

# https://github.com/ClickHouse/ClickHouse/issues/117113
# Mutation partition pruning must leave a predicate with a deferred `IN` set unpruned: the pruning
# pass and the asynchronous mutation execution evaluate the set independently, so rows in a partition
# that matches only the execution-time set would have no block number and escape the mutation. A
# parsed `IN some_table` carries a plain `ASTIdentifier`, not an `ASTTableIdentifier`, so the guard
# used to miss exactly the form the mutation validation lets through - an explicit subquery is
# rejected up front, a bare table identifier is not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --ast_fuzzer_runs 0 << 'EOF'
SET mutations_sync = 0;

DROP TABLE IF EXISTS t_prune_in_table_keys;
DROP TABLE IF EXISTS t_prune_in_table;
DROP TABLE IF EXISTS t_prune_in_table_alias;
DROP TABLE IF EXISTS t_prune_in_table_sub;
CREATE TABLE t_prune_in_table_keys (p UInt8) ENGINE = MergeTree ORDER BY p;
CREATE TABLE t_prune_in_table (p UInt8, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_prune_in_table', 'r1')
PARTITION BY p ORDER BY x;

INSERT INTO t_prune_in_table_keys VALUES (1);
INSERT INTO t_prune_in_table VALUES (1, 1), (2, 2);

SYSTEM STOP REPLICATION QUEUES t_prune_in_table;

-- The set holds only partition 1 right now, but the mutation has to cover every partition: it is
-- re-evaluated when the mutation runs.
ALTER TABLE t_prune_in_table DELETE WHERE p IN t_prune_in_table_keys;
-- A literal enumeration is a stable constant set, so it is still pruned to partition 1.
ALTER TABLE t_prune_in_table DELETE WHERE p IN (1);

-- A mutation entry becomes visible in `system.mutations` only after this replica pulls it from
-- ZooKeeper, which happens asynchronously; the pull is what `SYSTEM SYNC REPLICA ... PULL` waits
-- for, and it works while the replication queues are stopped.
SYSTEM SYNC REPLICA t_prune_in_table PULL;

SELECT mutation_id, `block_numbers.partition_id` FROM system.mutations
WHERE database = currentDatabase() AND table = 't_prune_in_table' ORDER BY mutation_id;

-- The same deferred set can reach the pruning pass through a column default: the analysis expands
-- `ALIAS` columns against the storage, so the raw predicate mentions only the column name while the
-- set is still evaluated twice. A bare table identifier is not a subquery node, so such a column
-- definition passes the validation that rejects subqueries in column defaults.
-- `max_replicated_mutations_in_queue = 0` keeps the `is_hit` mutations below pending even when the queue stop
-- is lifted (a replica restart, a server restart): they hit https://github.com/ClickHouse/ClickHouse/issues/117276
CREATE TABLE t_prune_in_table_alias
(
    p UInt8,
    x UInt64,
    is_hit UInt8 ALIAS p IN t_prune_in_table_keys,
    is_one UInt8 ALIAS p IN (1),
    is_hit_stored UInt8 DEFAULT p IN t_prune_in_table_keys
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_prune_in_table_alias', 'r1')
PARTITION BY p ORDER BY x
-- Without the implicit min-max indices: the index of the `ALIAS` column `is_hit` would evaluate the
-- deferred set on every insert, which fails with "Not-ready Set",
-- https://github.com/ClickHouse/ClickHouse/issues/118527
SETTINGS max_replicated_mutations_in_queue = 0, add_minmax_index_for_numeric_columns = 0;

-- The stored column is written explicitly: evaluating a deferred set in a column default on insert
-- is a separate problem, https://github.com/ClickHouse/ClickHouse/issues/117276
INSERT INTO t_prune_in_table_alias (p, x, is_hit_stored) VALUES (1, 1, 1), (2, 2, 0);

SYSTEM STOP REPLICATION QUEUES t_prune_in_table_alias;

-- Not pruned: the `ALIAS` expression hides a deferred set.
ALTER TABLE t_prune_in_table_alias DELETE WHERE is_hit;
-- Pruned to partition 1: the `ALIAS` expression is a stable constant set.
ALTER TABLE t_prune_in_table_alias DELETE WHERE is_one;
-- Not pruned: a qualified name reaches the same `ALIAS` column.
ALTER TABLE t_prune_in_table_alias DELETE WHERE t_prune_in_table_alias.is_hit;
-- Pruned to partition 1: a `DEFAULT` column is read as it was stored, so its definition is not
-- evaluated again and does not hide a deferred set.
ALTER TABLE t_prune_in_table_alias DELETE WHERE is_hit_stored AND p = 1;
-- Pruned to partition 1: inside the lambda, `is_hit` is the lambda parameter, which shadows the
-- `ALIAS` column of the same name.
ALTER TABLE t_prune_in_table_alias DELETE WHERE p = 1 AND arrayExists(is_hit -> is_hit = 1, [p]);
-- Not pruned: a name not bound by the lambda still reaches the `ALIAS` column from its body.
ALTER TABLE t_prune_in_table_alias DELETE WHERE arrayExists(y -> is_hit AND y = 1, [p]);

SYSTEM SYNC REPLICA t_prune_in_table_alias PULL;

SELECT mutation_id, `block_numbers.partition_id` FROM system.mutations
WHERE database = currentDatabase() AND table = 't_prune_in_table_alias' ORDER BY mutation_id;

-- A leading name part that matches the table name is not necessarily a table qualifier: the analyzer
-- resolves `t_prune_in_table_sub.is_hit` as the subcolumn `is_hit` of the column named after the table.
CREATE TABLE t_prune_in_table_sub
(
    p UInt8,
    x UInt64,
    t_prune_in_table_sub Tuple(is_hit UInt8) ALIAS tuple(p IN t_prune_in_table_keys)
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_prune_in_table_sub', 'r1')
PARTITION BY p ORDER BY x
SETTINGS max_replicated_mutations_in_queue = 0;

INSERT INTO t_prune_in_table_sub VALUES (1, 1), (2, 2);

SYSTEM STOP REPLICATION QUEUES t_prune_in_table_sub;

-- Not pruned: the subcolumn of the `ALIAS` column hides a deferred set.
ALTER TABLE t_prune_in_table_sub DELETE WHERE t_prune_in_table_sub.is_hit;

SYSTEM SYNC REPLICA t_prune_in_table_sub PULL;

SELECT mutation_id, `block_numbers.partition_id` FROM system.mutations
WHERE database = currentDatabase() AND table = 't_prune_in_table_sub' ORDER BY mutation_id;

DROP TABLE t_prune_in_table_sub;
DROP TABLE t_prune_in_table_alias;
DROP TABLE t_prune_in_table;
DROP TABLE t_prune_in_table_keys;
EOF
