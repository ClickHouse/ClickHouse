#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the fail point pauses the first mutate task of the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

# The selection of mutations for a mutate task caches the sizes of their predicates and whether a batch fits into
# `max_expanded_ast_elements` (500000 by default). A plain MergeTree keeps `metadata_version` at 0, so the cache must
# be invalidated by the metadata snapshot. Here a batch of 100 mutations fits while the alias is small, and the cache
# says so. Then the alias becomes about 10000 query tree nodes: the paused task reads the new metadata and fails,
# so the next selection must check the batch again and apply fewer mutations, instead of retrying the same batch forever.

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_mutations_alter_alias;
    CREATE TABLE t_mutations_alter_alias (x UInt32, a UInt32 ALIAS x) ENGINE = MergeTree ORDER BY x
        SETTINGS max_postpone_time_for_failed_mutations_ms = 0;
    INSERT INTO t_mutations_alter_alias SELECT number FROM numbers(100);
    SYSTEM STOP MERGES t_mutations_alter_alias;
"

# The predicates match no row, so the tasks delete nothing.
$CLICKHOUSE_CLIENT -q "
    SELECT 'ALTER TABLE t_mutations_alter_alias DELETE WHERE a = ' || toString(1000000 + number) || ';'
    FROM numbers(100)
    FORMAT TSVRaw
" | $CLICKHOUSE_CLIENT --mutations_sync 0

$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_in_prepare;
    SYSTEM START MERGES t_mutations_alter_alias;
    SYSTEM WAIT FAILPOINT mt_mutate_task_pause_in_prepare PAUSE;
"

# The value of the alias is the same, only its tree is larger. A wide function keeps the AST shallow.
$CLICKHOUSE_CLIENT -q "
    SELECT 'ALTER TABLE t_mutations_alter_alias MODIFY COLUMN a UInt32 ALIAS x + greatest('
        || arrayStringConcat(arrayMap(i -> 'toUInt8(0)', range(2000)), ', ') || ')'
    FORMAT TSVRaw
" | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -q "
    SYSTEM NOTIFY FAILPOINT mt_mutate_task_pause_in_prepare;
    SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_in_prepare;
"

wait_for_all_mutations "t_mutations_alter_alias"

$CLICKHOUSE_CLIENT -q "
    SELECT countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutations_alter_alias';
    SELECT count() FROM t_mutations_alter_alias;
    DROP TABLE t_mutations_alter_alias;
"
