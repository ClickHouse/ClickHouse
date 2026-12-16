#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0"

wait_part_log()
{
    local tbl=$1 min_cnt=${2:-1} deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log" >/dev/null
        [[ $($CLICKHOUSE_CLIENT --query "SELECT count() >= ${min_cnt} FROM system.part_log WHERE database = currentDatabase() AND table = '${tbl}' AND event_type = 'MutatePart' AND error = 0") == 1 ]] && return 0
        sleep 0.1
    done
    return 1
}

wait_mutations_done()
{
    local tbl=$1 deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [[ $($CLICKHOUSE_CLIENT --query "SELECT countIf(NOT is_done) = 0 FROM system.mutations WHERE database = currentDatabase() AND table = '${tbl}'") == 1 ]] && return 0
        sleep 0.05
    done
    return 1
}

for mode in 0 1; do
    tbl="t_matrix_${mode}" wtbl="t_win_${mode}" atbl="t_agg_${mode}" gtbl="t_guard_throw_${mode}"
    $CLICKHOUSE_CLIENT --max_bytes_in_set=10000000000 --multiquery <<SQL
DROP TABLE IF EXISTS ${tbl}, ${wtbl}, ${atbl}, ${gtbl};
CREATE TABLE ${tbl} (id UInt64, g1 UInt32, g2 Int16, g3 Enum8('a' = 1, 'b' = 2), g4 Date, u8 UInt8, u16 UInt16, u128 UInt128, u256 UInt256, uu UUID, dt DateTime64(3, 'UTC'), dec Decimal64(2), fs FixedString(16))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    number_of_free_entries_in_pool_to_execute_mutation = 0, count_affected_rows_in_mutations = 1, enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${mode};
INSERT INTO ${tbl}
SELECT number, toUInt32(number % 3), toInt16(number % 2), CAST(if(number % 2 = 0, 'a', 'b'), 'Enum8(\'a\' = 1, \'b\' = 2)'),
    toDate('2026-01-01') + (number % 2), toUInt8(number), toUInt16(number * 10), toUInt128(number), toUInt256(number),
    reinterpretAsUUID(toUInt128(number + 100)), toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + number, toDecimal64(number, 2), toFixedString(toString(number), 16)
FROM numbers(32);
SYSTEM STOP MERGES ${tbl};
ALTER TABLE ${tbl} UPDATE _row_exists = 0 WHERE id IN (0, 1) SETTINGS mutations_sync = 0;
ALTER TABLE ${tbl} UPDATE _row_exists = 0 WHERE id IN (2) SETTINGS mutations_sync = 0;
SYSTEM START MERGES ${tbl};
SQL
    wait_mutations_done "${tbl}"
    $CLICKHOUSE_CLIENT --max_bytes_in_set=10000000000 --multiquery <<SQL
ALTER TABLE ${tbl} UPDATE _row_exists = 0 WHERE u8 IN (toUInt8(21)), UPDATE _row_exists = 0 WHERE u8 IN (toUInt8(22)) SETTINGS mutations_sync = 2;
ALTER TABLE ${tbl}
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(number) FROM numbers(3, 1)),
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(number) FROM numbers(0) WHERE number > 100),
    UPDATE _row_exists = 0 WHERE id IN (4),
    UPDATE _row_exists = 0 WHERE (g1, u16) IN ((toUInt32(2), toUInt16(50))),
    UPDATE _row_exists = 0 WHERE (g1, u16) IN (SELECT (toUInt32(0), toUInt16(60))),
    UPDATE _row_exists = 0 WHERE (g1, u16) IN (SELECT (toUInt32(1), toUInt16(70))),
    UPDATE _row_exists = 0 WHERE 2 = g1 AND g2 = 0 AND g3 = 'a' AND g4 = toDate('2026-01-01') AND u128 IN (SELECT toUInt128(8)),
    UPDATE _row_exists = 0 WHERE g4 = toDate('2026-01-01') AND g3 = 'a' AND g2 = 0 AND g1 = 2 AND u128 IN (toUInt128(14)),
    UPDATE _row_exists = 0 WHERE g1 = 99 AND u128 IN (toUInt128(9)),
    UPDATE _row_exists = 0 WHERE u256 IN (SELECT toUInt256(10)),
    UPDATE _row_exists = 0 WHERE u256 IN (SELECT toUInt256(11))
SETTINGS mutations_sync = 2;
ALTER TABLE ${tbl}
    UPDATE _row_exists = 0 WHERE uu IN (SELECT reinterpretAsUUID(toUInt128(112))),
    UPDATE _row_exists = 0 WHERE uu IN (SELECT reinterpretAsUUID(toUInt128(113))),
    UPDATE _row_exists = 0 WHERE dt IN (SELECT toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + 15),
    UPDATE _row_exists = 0 WHERE dt IN (SELECT toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + 16),
    UPDATE _row_exists = 0 WHERE dec IN (toDecimal64(17, 2)),
    UPDATE _row_exists = 0 WHERE dec IN (SELECT toDecimal64(18, 2)),
    UPDATE _row_exists = 0 WHERE fs IN (toFixedString('19', 16)),
    UPDATE _row_exists = 0 WHERE fs IN (SELECT toFixedString('20', 16))
SETTINGS mutations_sync = 2;
CREATE TABLE ${wtbl} (id UInt64, g UInt32, b Bool, f Float64, payload UInt32, INDEX idx payload TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    count_affected_rows_in_mutations = 1, enable_row_mask_update_coalescing = 0, max_row_mask_typed_set_union_groups = 2, enable_row_mask_typed_set_union = ${mode};
INSERT INTO ${wtbl} SELECT number, number % 4, (number % 2) = 1, if(number = 1, -0.0, toFloat64(number)), 0 FROM numbers(32);
ALTER TABLE ${wtbl} UPDATE _row_exists = 0 WHERE f IN (SELECT 0.0), UPDATE _row_exists = 0 WHERE f IN (SELECT 2.0) SETTINGS mutations_sync = 2;
ALTER TABLE ${wtbl} UPDATE _row_exists = 0 WHERE b IN (SELECT toUInt8(2)), UPDATE _row_exists = 0 WHERE b IN (SELECT toUInt8(0)) SETTINGS mutations_sync = 2;
ALTER TABLE ${wtbl}
    UPDATE _row_exists = 0 WHERE g = 0 AND id IN (SELECT toUInt64(1000)),
    UPDATE _row_exists = 0 WHERE g = 0 AND id IN (SELECT toUInt64(1001)),
    UPDATE _row_exists = 0 WHERE g = 1 AND id IN (SELECT toUInt64(5)),
    UPDATE _row_exists = 0 WHERE g = 1 AND id IN (SELECT toUInt64(5)),
    UPDATE _row_exists = 0 WHERE g = 2 AND id IN (SELECT toUInt64(18)),
    UPDATE _row_exists = 0 WHERE g = 2 AND id IN (SELECT toUInt64(22)),
    UPDATE payload = 77 WHERE id = 7,
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(9)),
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(11)),
    MATERIALIZE INDEX idx
SETTINGS mutations_sync = 2;
CREATE TABLE ${atbl} (id UInt64, agg AggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    count_affected_rows_in_mutations = 1, enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${mode};
INSERT INTO ${atbl} SELECT number, sumState(toUInt64(number + 1)) FROM numbers(200000) GROUP BY number;
ALTER TABLE ${atbl} UPDATE _row_exists = 0 WHERE id IN (10, 190000) SETTINGS mutations_sync = 2;
ALTER TABLE ${atbl}
    UPDATE _row_exists = 0 WHERE id IN (SELECT arrayJoin([toUInt64(10)])),
    UPDATE _row_exists = 0 WHERE id IN (SELECT arrayJoin([toUInt64(190000), toUInt64(190001), toUInt64(190002)])),
    UPDATE _row_exists = 0 WHERE id IN (SELECT arrayJoin([toUInt64(190002), toUInt64(190003)]))
SETTINGS mutations_sync = 2;
CREATE TABLE ${gtbl} (k UInt64, dec Decimal64(0)) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    count_affected_rows_in_mutations = 1, enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${mode};
INSERT INTO ${gtbl} SELECT number, toDecimal64(1, 0) FROM numbers(8);
ALTER TABLE ${gtbl}
    UPDATE _row_exists = 0 WHERE dec = toUInt64(1) AND k IN (SELECT toUInt64(0)),
    UPDATE _row_exists = 0 WHERE dec = toUInt64(1) AND k IN (SELECT toUInt64(1)),
    UPDATE _row_exists = 0 WHERE dec = toDecimal64(1, 2) AND k IN (SELECT toUInt64(2)),
    UPDATE _row_exists = 0 WHERE dec = toDecimal64(1, 2) AND k IN (SELECT toUInt64(3))
SETTINGS mutations_sync = 2;
SQL
    wait_part_log "${tbl}"
    wait_part_log "${wtbl}"
    wait_part_log "${atbl}"
    wait_part_log "${gtbl}"
done

$CLICKHOUSE_CLIENT --multiquery <<'SQL'
DROP TABLE IF EXISTS t_non_mask_update;
CREATE TABLE t_non_mask_update (id UInt64, payload UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 1;
INSERT INTO t_non_mask_update SELECT number, 0 FROM numbers(1, 6);
ALTER TABLE t_non_mask_update
    UPDATE payload = 10 WHERE id IN (1, 2),
    UPDATE payload = 20 WHERE id IN (3, 4)
    SETTINGS mutations_sync = 2;
SQL
wait_part_log "t_non_mask_update"

$CLICKHOUSE_CLIENT --multiquery <<'SQL'
SYSTEM FLUSH LOGS part_log;
SELECT 'matrix_parity',
    (SELECT groupArray((id, _row_exists)) FROM (SELECT id, _row_exists FROM t_matrix_0 ORDER BY id SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((id, _row_exists)) FROM (SELECT id, _row_exists FROM t_matrix_1 ORDER BY id SETTINGS apply_deleted_mask = 0)),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_matrix_0')
    = (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_matrix_1'),
    if((SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_matrix_1') LIKE '%Shared%', 1,
       (SELECT sum(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_matrix_1') = 22);

SELECT 'matrix_events',
    (SELECT sum(ProfileEvents['RowMaskTypedSetUnionPrechecks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_matrix_0' AND event_type = 'MutatePart') = 0,
    (SELECT sum(ProfileEvents['RowMaskTypedSetUnionPrechecks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_matrix_1' AND event_type = 'MutatePart')
        >= if((SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_matrix_1') LIKE '%Shared%', 1, 2),
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_matrix_0' AND event_type = 'MutatePart') = 0,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_matrix_1' AND event_type = 'MutatePart')
        >= if((SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_matrix_1') LIKE '%Shared%', 3, 4);

SELECT 'window_parity',
    (SELECT groupArray((id, payload, _row_exists)) FROM (SELECT id, payload, _row_exists FROM t_win_0 ORDER BY id SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((id, payload, _row_exists)) FROM (SELECT id, payload, _row_exists FROM t_win_1 ORDER BY id SETTINGS apply_deleted_mask = 0)),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_win_0')
    = (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_win_1');

SELECT 'window_batches',
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_win_0' AND event_type = 'MutatePart') = 0,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_win_1' AND event_type = 'MutatePart') >= 3;

SELECT 'agg_multiblock_parity',
    (SELECT (count(), sum(_row_exists), groupArrayIf((id, _row_exists), id <= 15 OR id BETWEEN 189998 AND 190005)) FROM (SELECT id, _row_exists FROM t_agg_0 ORDER BY id SETTINGS apply_deleted_mask = 0))
    = (SELECT (count(), sum(_row_exists), groupArrayIf((id, _row_exists), id <= 15 OR id BETWEEN 189998 AND 190005)) FROM (SELECT id, _row_exists FROM t_agg_1 ORDER BY id SETTINGS apply_deleted_mask = 0)),
    (SELECT (count(), sum(v)) FROM (SELECT id, sumMerge(agg) AS v FROM t_agg_0 GROUP BY id))
    = (SELECT (count(), sum(v)) FROM (SELECT id, sumMerge(agg) AS v FROM t_agg_1 GROUP BY id)),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_agg_0')
    = (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_agg_1'),
    if((SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = 't_agg_1') LIKE '%Shared%', 1,
       (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_agg_1') = [2, 0, 2, 1]);

SELECT 'agg_multiblock_events',
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionSkippedBlocks']) + sum(ProfileEvents['RowMaskReadySubquerySetUnionFallbackBlocks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_agg_0' AND event_type = 'MutatePart') = 0,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_agg_1' AND event_type = 'MutatePart') >= 1,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionSkippedBlocks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_agg_1' AND event_type = 'MutatePart') >= 2,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionFallbackBlocks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_agg_1' AND event_type = 'MutatePart') >= 1;

SELECT 'guard_throw_skipped',
    (SELECT groupArray((k, _row_exists)) FROM (SELECT k, _row_exists FROM t_guard_throw_0 ORDER BY k SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((k, _row_exists)) FROM (SELECT k, _row_exists FROM t_guard_throw_1 ORDER BY k SETTINGS apply_deleted_mask = 0)),
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_guard_throw_1' AND event_type = 'MutatePart') = 0;

SELECT 'non_mask_update_events',
    (SELECT groupArray((id, payload)) FROM (SELECT id, payload FROM t_non_mask_update ORDER BY id)) = [(1, 10), (2, 10), (3, 20), (4, 20), (5, 0), (6, 0)],
    (SELECT count() FROM system.part_log WHERE database = currentDatabase() AND table = 't_non_mask_update' AND event_type = 'MutatePart' AND error = 0) >= 1,
    (SELECT sum(ProfileEvents['RowMaskTypedSetUnionPrechecks']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_non_mask_update' AND event_type = 'MutatePart') = 0,
    (SELECT sum(ProfileEvents['RowMaskReadySubquerySetUnionBatches']) FROM system.part_log WHERE database = currentDatabase() AND table = 't_non_mask_update' AND event_type = 'MutatePart') = 0;

DROP TABLE t_matrix_0, t_matrix_1, t_win_0, t_win_1, t_agg_0, t_agg_1, t_guard_throw_0, t_guard_throw_1, t_non_mask_update;
SQL

local_mt_engine="Merge""Tree"
local_agg_engine="Aggregating${local_mt_engine}"
local_mem_engine="Mem""ory"
$CLICKHOUSE_LOCAL --enable_named_columns_in_function_tuple 1 --multiquery <<SQL
CREATE TABLE ev_snap (step String, batches UInt64, prechecks UInt64) ENGINE = ${local_mem_engine};
CREATE TABLE t_named_cnt1_0 (id UInt64, a UInt64, b UInt64, s AggregateFunction(sum, UInt64)) ENGINE = ${local_agg_engine} ORDER BY (id, a, b)
SETTINGS index_granularity = 1024, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 0, count_affected_rows_in_mutations = 1;
CREATE TABLE t_named_cnt1_1 AS t_named_cnt1_0 SETTINGS enable_row_mask_typed_set_union = 1;
CREATE TABLE t_named_cnt0_0 AS t_named_cnt1_0 SETTINGS count_affected_rows_in_mutations = 0;
CREATE TABLE t_named_cnt0_1 AS t_named_cnt0_0 SETTINGS enable_row_mask_typed_set_union = 1;
CREATE TABLE t_named_same_0 AS t_named_cnt1_0;
CREATE TABLE t_named_same_1 AS t_named_cnt1_1;
CREATE TABLE t_named_lit_0 AS t_named_cnt1_0;
CREATE TABLE t_named_lit_1 AS t_named_cnt1_1;
CREATE TABLE t_named_lit_same_1 AS t_named_cnt1_1;

INSERT INTO t_named_cnt1_0
SELECT id, a, b, sumState(toUInt64(1))
FROM (
    SELECT toUInt64(1) AS id, toUInt64(1) AS a, toUInt64(2) AS b
    UNION ALL SELECT toUInt64(2), toUInt64(2), toUInt64(1)
    UNION ALL SELECT toUInt64(10 + number), toUInt64(50000 + number), toUInt64(50000 + number) FROM numbers(70000)
    UNION ALL SELECT toUInt64(80001), toUInt64(10), toUInt64(20)
    UNION ALL SELECT toUInt64(80002), toUInt64(20), toUInt64(10)
    UNION ALL SELECT toUInt64(90000), toUInt64(99), toUInt64(99)
) GROUP BY id, a, b;
INSERT INTO t_named_cnt1_1 SELECT * FROM t_named_cnt1_0;
INSERT INTO t_named_cnt0_0 SELECT * FROM t_named_cnt1_0;
INSERT INTO t_named_cnt0_1 SELECT * FROM t_named_cnt1_0;
INSERT INTO t_named_same_0 SELECT * FROM t_named_cnt1_0;
INSERT INTO t_named_same_1 SELECT * FROM t_named_cnt1_0;
INSERT INTO t_named_lit_0 SELECT * FROM t_named_cnt1_0 WHERE a < 100;
INSERT INTO t_named_lit_1 SELECT * FROM t_named_lit_0;
INSERT INTO t_named_lit_same_1 SELECT * FROM t_named_lit_0;

INSERT INTO ev_snap SELECT 's0', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;
ALTER TABLE t_named_cnt1_0
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
ALTER TABLE t_named_cnt1_1
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's1', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;

ALTER TABLE t_named_cnt0_0
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
ALTER TABLE t_named_cnt0_1
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's2', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;

ALTER TABLE t_named_same_0
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
ALTER TABLE t_named_same_1
    UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(90000)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(10) AS x, toUInt64(20) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's3', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;

ALTER TABLE t_named_lit_0
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
ALTER TABLE t_named_lit_1
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's4', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;

ALTER TABLE t_named_lit_same_1
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's5', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') FROM system.events;

SELECT 'named_tuple_parity',
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_cnt1_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (20, 10)],
    (SELECT count() FROM t_named_cnt1_0) = (SELECT count() FROM t_named_cnt1_1),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE table = 't_named_cnt1_1') = [1, 1, 1],
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_cnt0_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (20, 10)],
    (SELECT count() FROM t_named_cnt0_0) = (SELECT count() FROM t_named_cnt0_1),
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_same_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (10, 20)],
    (SELECT count() FROM t_named_same_0) = (SELECT count() FROM t_named_same_1),
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_lit_1 ORDER BY a, b)) = [(2, 1), (20, 10)],
    (SELECT groupArray((a, b, _row_exists)) FROM (SELECT a, b, _row_exists FROM t_named_lit_0 ORDER BY a, b SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((a, b, _row_exists)) FROM (SELECT a, b, _row_exists FROM t_named_lit_1 ORDER BY a, b SETTINGS apply_deleted_mask = 0));

SELECT 'named_tuple_events',
    (SELECT batches FROM ev_snap WHERE step = 's1') = (SELECT batches FROM ev_snap WHERE step = 's0'),
    (SELECT batches FROM ev_snap WHERE step = 's2') = (SELECT batches FROM ev_snap WHERE step = 's1'),
    (SELECT batches FROM ev_snap WHERE step = 's3') > (SELECT batches FROM ev_snap WHERE step = 's2'),
    (SELECT prechecks FROM ev_snap WHERE step = 's4') = (SELECT prechecks FROM ev_snap WHERE step = 's3'),
    (SELECT prechecks FROM ev_snap WHERE step = 's5') > (SELECT prechecks FROM ev_snap WHERE step = 's4');
SQL

# The first command covers the part, so the precheck can short-circuit. During
# the rewrite, IN must throw before z = 0 can hide the named Tuple cast.
for mode in 0 1; do
    if result=$($CLICKHOUSE_LOCAL --enable_named_columns_in_function_tuple=1 --compile_expressions=0 \
        --short_circuit_function_evaluation=force_enable --short_circuit_function_evaluation_reorder_arguments=0 \
        --optimize_move_to_prewhere=0 --multiquery --query "
        CREATE TABLE t (id UInt64, a UInt8, b FixedString(4), z UInt8) ENGINE = ${local_mt_engine} ORDER BY id
        SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
                 enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = ${mode}, count_affected_rows_in_mutations = 0;
        INSERT INTO t VALUES (1, 1, 'abcd', 1), (2, 2, 'abcd', 1);
        ALTER TABLE t
            UPDATE _row_exists = 0 WHERE id IN (SELECT toUInt64(number + 1) FROM numbers(2)),
            UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt8(1) AS x, toFixedString('abcd', 4) AS y)) AND z = 0,
            UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (SELECT tuple(toUInt8(2) AS x, toFixedString('abcd', 4) AS y)) AND z = 0
            SETTINGS mutations_sync = 2;" 2>&1); then
        echo "Expected named Tuple cast failure with union=${mode}" >&2
        exit 1
    fi
    [[ "$result" == *"Code: 341."*"Code: 48."*"CAST AS FixedString"* ]] || { echo "$result" >&2; exit 1; }
    echo "named_tuple_cast_error_${mode}"
done

# Each source has 80 keys, but their union has only 81. Checking only the final
# Set would accept both tight limits. Admission must budget for all 160 keys
# (including growth past the initial hash table's 128-key capacity).
check_precheck_limits()
{
    local label=$1 rows=$2 bytes=$3
    $CLICKHOUSE_LOCAL --max_rows_in_set "$rows" --max_bytes_in_set "$bytes" --multiquery <<SQL
CREATE TABLE t (n UInt64) ENGINE = ${local_mt_engine} ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 1;
INSERT INTO t SELECT number FROM numbers(1, 82);
ALTER TABLE t
    UPDATE _row_exists = 0 WHERE n IN range(1, 81),
    UPDATE _row_exists = 0 WHERE n IN range(2, 82)
    SETTINGS mutations_sync = 2;
SELECT '$label', (SELECT groupArray(n) FROM t), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') > 0
FROM system.events;
SQL
}

check_precheck_limits precheck_fits 160 65536
check_precheck_limits precheck_rows 81 65536
check_precheck_limits precheck_bytes 160 8192

# Same total and same union. Only the second split requires materializing
# more than one block in a single uninterruptible getKeyColumns call.
for split in 40000 79998; do
    $CLICKHOUSE_LOCAL --multiquery <<SQL
CREATE TABLE t (n UInt64) ENGINE = ${local_mt_engine} ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 1,
         max_row_mask_typed_set_union_source_rows = 80000, max_row_mask_typed_set_union_source_key_bytes = 640000;
INSERT INTO t VALUES (1), (80000);
ALTER TABLE t
    UPDATE _row_exists = 0 WHERE n IN range(0, ${split}),
    UPDATE _row_exists = 0 WHERE n IN range(${split}, 80000)
    SETTINGS mutations_sync = 2;
SELECT 'precheck_split_${split}', (SELECT groupArray(n) FROM t), sumIf(value, event = 'RowMaskTypedSetUnionPrechecks') > 0
FROM system.events;
SQL
done
