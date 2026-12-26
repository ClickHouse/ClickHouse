#!/usr/bin/env bash
# Tags: no-fasttest, no-shared-merge-tree
# no-fasttest: needs the SZ3 library
# no-shared-merge-tree: the test uses `SYSTEM STOP MERGES` to keep the mutations of a plain local
# MergeTree table queued, so that they could be executed by one mutation task.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --allow_recompress_column=1 --enable_sz3_codec=1"

# A lossy `RECOMPRESS COLUMN` queued before a skip index, a projection or a `MATERIALIZED` column
# depending on the column is added, followed by the materialization of that dependent. The part
# does not have the dependent, so the recompression does not reject it, but if both mutations ran in
# one task, the task would build the dependent from the values as they were before the
# recompression. `RECOMPRESS COLUMN` is not combined with other mutations, so the materialization
# reads the recompressed values and the dependent stays consistent with the base part.
#
# The test waits for the queued mutations to finish rather than issuing another synchronous
# materialization, which would rebuild the dependent and hide a stale result of the queued one.

wait_for_mutations()
{
    local table=$1
    for _ in {1..600}
    do
        pending=$(${CLICKHOUSE_CLIENT} --query "
            SELECT count() FROM system.mutations
            WHERE database = currentDatabase() AND table = '$table' AND NOT is_done AND latest_fail_reason = ''")
        if [[ "$pending" == "0" ]]; then break; fi
        sleep 0.3
    done
}

# Creates the table with the `SZ3` codec declared after the insert, so the existing part still holds
# the exact values and the queued recompression changes them.
prepare_table()
{
    local table=$1
    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE $table (key UInt64, val Float64 CODEC(ZSTD(1)))
        ENGINE = MergeTree ORDER BY key
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 100"
    ${CLICKHOUSE_CLIENT} --query "INSERT INTO $table SELECT number, sin(number / 100.) * 100 FROM numbers(1000)"
    ${CLICKHOUSE_CLIENT} --query "ALTER TABLE $table MODIFY COLUMN val Float64 CODEC(SZ3('ALGO_INTERP', 'ABS', 0.01))"
    ${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES $table"
    ${CLICKHOUSE_CLIENT} --mutations_sync 0 --query "ALTER TABLE $table RECOMPRESS COLUMN val"
}

prepare_table t_recompress_index
${CLICKHOUSE_CLIENT} --query "ALTER TABLE t_recompress_index ADD INDEX idx val TYPE set(10000) GRANULARITY 1"
${CLICKHOUSE_CLIENT} --mutations_sync 0 --query "ALTER TABLE t_recompress_index MATERIALIZE INDEX idx"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_recompress_index"
wait_for_mutations t_recompress_index

${CLICKHOUSE_CLIENT} --query "
    SELECT 'index';
    CREATE TABLE expected_index ENGINE = Memory AS SELECT val FROM t_recompress_index SETTINGS use_skip_indexes = 0;
    SELECT count() FROM t_recompress_index WHERE val IN (SELECT val FROM expected_index)
    SETTINGS use_skip_indexes = 0;
    SELECT count() FROM t_recompress_index WHERE val IN (SELECT val FROM expected_index)
    SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx';"

prepare_table t_recompress_projection
${CLICKHOUSE_CLIENT} --query "ALTER TABLE t_recompress_projection ADD PROJECTION p (SELECT key, val ORDER BY val)"
${CLICKHOUSE_CLIENT} --mutations_sync 0 --query "ALTER TABLE t_recompress_projection MATERIALIZE PROJECTION p"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_recompress_projection"
wait_for_mutations t_recompress_projection

${CLICKHOUSE_CLIENT} --query "
    SELECT 'projection';
    CREATE TABLE expected_projection ENGINE = Memory AS SELECT val FROM t_recompress_projection SETTINGS optimize_use_projections = 0;
    SELECT count() FROM t_recompress_projection WHERE val IN (SELECT val FROM expected_projection)
    SETTINGS optimize_use_projections = 0;
    SELECT count() FROM t_recompress_projection WHERE val IN (SELECT val FROM expected_projection)
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;"

prepare_table t_recompress_materialized
${CLICKHOUSE_CLIENT} --query "ALTER TABLE t_recompress_materialized ADD COLUMN m Float64 MATERIALIZED val * 2"
${CLICKHOUSE_CLIENT} --mutations_sync 0 --query "ALTER TABLE t_recompress_materialized MATERIALIZE COLUMN m"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_recompress_materialized"
wait_for_mutations t_recompress_materialized

${CLICKHOUSE_CLIENT} --query "
    SELECT 'materialized';
    SELECT count(), countIf(m != val * 2) FROM t_recompress_materialized;"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'mutations not done', count() FROM system.mutations
    WHERE database = currentDatabase() AND table LIKE 't_recompress_%' AND NOT is_done;"

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE t_recompress_index;
    DROP TABLE t_recompress_projection;
    DROP TABLE t_recompress_materialized;
    DROP TABLE expected_index;
    DROP TABLE expected_projection;"
