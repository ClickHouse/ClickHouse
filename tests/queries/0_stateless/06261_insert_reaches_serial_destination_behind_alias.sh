#!/usr/bin/env bash
# `InsertDependenciesBuilder::insertReachesSerialDestination` decides whether the `max_insert_threads`
# write fan-out of an `INSERT` into an `Alias` destination is safe. A `NestedInsertSink` forwards the write
# through a *nested* `INSERT` into the target (docs/reference/engines/table-engines/special/alias.mdx:
# "All read and write operations are forwarded to the target table"), so the dependent-view graph of
# that target is invisible to the outer builder and has to be walked separately. If something reached
# that way cannot take a parallel write, the whole insert must fall back to a single sink chain.
#
# Two reasons make a destination serial there, and both are checked below:
#   - a dependent materialized view whose target table is gone, so there is no destination to check;
#   - an order-sensitive engine while the input order is preserved. `CollapsingMergeTree` resolves
#     rows of an equal sorting key by the order in which they were written (see the "Algorithm"
#     section of docs/reference/engines/table-engines/mergetree-family/collapsingmergetree.mdx and
#     `MergeTreeData::isInsertOrderSensitive` in src/Storages/MergeTree/MergeTreeData.cpp), which
#     parallel sinks do not preserve.
#
# Every case is a control/case pair over one topology: `EXPLAIN PIPELINE` has as many `NestedInsertSink`s as
# the pinned `max_insert_threads` (4) while the hidden graph is harmless, and exactly 1 once it
# reaches a serial destination.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Pin max_threads and the memory-based thread clamping so that the number of parallel insert streams
# is the same on every machine, and parallel_view_processing because the fan-out of the dependent
# view chains is what the scan protects. Strict insert block limits are a second, independent reason
# to stay single-stream (see 04611_max_insert_threads_alias_dedup_fanout), so keep them off.
# On a host with as many cores as the pinned max_threads, that pin equals the default and is dropped
# as unchanged, so max_threads stays `auto`, which is lowered to the fair share of CPU slots: pin
# use_concurrency_control_for_max_threads too.
SETTINGS="--max_threads=8 --max_threads_min_free_memory_per_thread=0"
SETTINGS="$SETTINGS --max_insert_threads_min_free_memory_per_thread=0 --max_insert_threads=4"
SETTINGS="$SETTINGS --parallel_view_processing=1 --use_strict_insert_block_limits=0"
SETTINGS="$SETTINGS --use_concurrency_control_for_max_threads=0"

alias_sinks() { $CLICKHOUSE_CLIENT $SETTINGS -q "EXPLAIN PIPELINE $1" | grep -c "NestedInsertSink"; }

# A database supplied with `clickhouse-test --database` is not dropped after the test, so every
# object created below is removed again - children before their targets - once before the first case
# and once on exit. That keeps the supplied database reusable and the script repeatable.
FIXTURES="a_alias a_mv a_mv_target a_src b_alias b_mv2 b_mv1 b_coll b_plain b_hop_alias b_hop b_src"
FIXTURES="$FIXTURES c_mv_alias c_mv2 c_coll c_plain c_mv c_mv_target c_src"
drop_fixtures() {
    local sql=""
    for name in $FIXTURES; do sql="$sql DROP TABLE IF EXISTS $name;"; done
    $CLICKHOUSE_CLIENT -q "$sql"
}
drop_fixtures
trap drop_fixtures EXIT

# Case A: alias -> src, and src has a dependent materialized view. The view's own target table is
# dropped while the view stays, so the nested INSERT has no destination to write the view result to.
$CLICKHOUSE_CLIENT -q "CREATE TABLE a_src (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE a_mv_target (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW a_mv TO a_mv_target AS SELECT x FROM a_src"
$CLICKHOUSE_CLIENT -q "CREATE TABLE a_alias ENGINE = Alias('a_src')"

# Control: the view target is a plain MergeTree, nothing behind the hop is serial.
alias_sinks "INSERT INTO a_alias VALUES (1)"
# Case: with the view target gone the hop reaches no destination at all and the insert goes serial.
$CLICKHOUSE_CLIENT -q "DROP TABLE a_mv_target"
alias_sinks "INSERT INTO a_alias VALUES (1)"

# Case B: a second alias hop *inside* the hidden graph - alias -> src, src has a materialized view
# whose target is itself an alias, and that alias' target has a dependent view of its own. The
# order-sensitive engine sits at the end of that chain, two hops away from the inserted table.
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_src (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_hop (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_hop_alias ENGINE = Alias('b_hop')"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW b_mv1 TO b_hop_alias AS SELECT x FROM b_src"
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_plain (x UInt64, sign Int8) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_coll (x UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW b_mv2 TO b_plain AS SELECT x, 1::Int8 AS sign FROM b_hop"
$CLICKHOUSE_CLIENT -q "CREATE TABLE b_alias ENGINE = Alias('b_src')"

# Control: every destination of the chain takes parallel writes.
alias_sinks "INSERT INTO b_alias VALUES (1)"
# Case: the last destination of the chain collapses by insertion order, so the fan-out is dropped.
$CLICKHOUSE_CLIENT -q "DROP TABLE b_mv2"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW b_mv2 TO b_coll AS SELECT x, 1::Int8 AS sign FROM b_hop"
alias_sinks "INSERT INTO b_alias VALUES (1)"

# The serial fallback must still deliver every row through both alias hops and both views.
seq 1 100 | $CLICKHOUSE_CLIENT $SETTINGS -q "INSERT INTO b_alias FORMAT TSV"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM b_src), (SELECT count() FROM b_hop), (SELECT count() FROM b_coll)"

# Case C: the alias points at a materialized view instead of a table, so the hidden graph starts at
# the view's target table, which has a dependent view of its own.
$CLICKHOUSE_CLIENT -q "CREATE TABLE c_src (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE c_mv_target (x UInt64) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW c_mv TO c_mv_target AS SELECT x FROM c_src"
$CLICKHOUSE_CLIENT -q "CREATE TABLE c_mv_alias ENGINE = Alias('c_mv')"
$CLICKHOUSE_CLIENT -q "CREATE TABLE c_plain (x UInt64, sign Int8) ENGINE = MergeTree ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE TABLE c_coll (x UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY x"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW c_mv2 TO c_plain AS SELECT x, 1::Int8 AS sign FROM c_mv_target"

# Control: the dependent view behind the view's target table writes to a plain MergeTree.
alias_sinks "INSERT INTO c_mv_alias VALUES (1)"
# Case: it writes to the order-sensitive engine, so the insert into the alias goes serial.
$CLICKHOUSE_CLIENT -q "DROP TABLE c_mv2"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW c_mv2 TO c_coll AS SELECT x, 1::Int8 AS sign FROM c_mv_target"
alias_sinks "INSERT INTO c_mv_alias VALUES (1)"
