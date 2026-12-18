#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

local_mt_engine="Merge""Tree"
local_agg_engine="Aggregating${local_mt_engine}"
local_mem_engine="Mem""ory"
$CLICKHOUSE_LOCAL --enable_named_columns_in_function_tuple 1 --multiquery <<SQL
CREATE TABLE ev_snap (step String, batches UInt64) ENGINE = ${local_mem_engine};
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
CREATE TABLE t_named_lit_same_1 AS t_named_cnt0_1;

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

INSERT INTO ev_snap SELECT 's0', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;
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
INSERT INTO ev_snap SELECT 's1', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;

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
INSERT INTO ev_snap SELECT 's2', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;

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
INSERT INTO ev_snap SELECT 's3', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;

ALTER TABLE t_named_lit_0
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
ALTER TABLE t_named_lit_1
    UPDATE _row_exists = 0 WHERE tuple(a, b) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's4', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;

ALTER TABLE t_named_lit_same_1
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(10) AS x, toUInt64(20) AS y), tuple(toUInt64(99) AS x, toUInt64(99) AS y)),
    UPDATE _row_exists = 0 WHERE tuple(a AS y, b AS x) IN (tuple(toUInt64(1) AS x, toUInt64(2) AS y), tuple(toUInt64(1) AS x, toUInt64(2) AS y))
    SETTINGS mutations_sync = 2;
INSERT INTO ev_snap SELECT 's5', sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') FROM system.events;

SELECT 'named_tuple_parity',
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_cnt1_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (20, 10)],
    (SELECT count() FROM t_named_cnt1_0) = (SELECT count() FROM t_named_cnt1_1),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_named_cnt1_1') = [1, 1, 1],
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_cnt0_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (20, 10)],
    (SELECT count() FROM t_named_cnt0_0) = (SELECT count() FROM t_named_cnt0_1),
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_same_1 WHERE a < 100 ORDER BY a, b)) = [(1, 2), (10, 20)],
    (SELECT count() FROM t_named_same_0) = (SELECT count() FROM t_named_same_1),
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_lit_1 ORDER BY a, b)) = [(2, 1), (20, 10)],
    (SELECT groupArray((a, b)) FROM (SELECT a, b FROM t_named_lit_same_1 ORDER BY a, b)) = [(2, 1), (20, 10)],
    (SELECT groupArray((a, b, _row_exists)) FROM (SELECT a, b, _row_exists FROM t_named_lit_0 ORDER BY a, b SETTINGS apply_deleted_mask = 0))
    = (SELECT groupArray((a, b, _row_exists)) FROM (SELECT a, b, _row_exists FROM t_named_lit_1 ORDER BY a, b SETTINGS apply_deleted_mask = 0));

SELECT 'named_tuple_events',
    (SELECT batches FROM ev_snap WHERE step = 's1') = (SELECT batches FROM ev_snap WHERE step = 's0'),
    (SELECT batches FROM ev_snap WHERE step = 's2') = (SELECT batches FROM ev_snap WHERE step = 's1'),
    (SELECT batches FROM ev_snap WHERE step = 's3') > (SELECT batches FROM ev_snap WHERE step = 's2'),
    (SELECT batches FROM ev_snap WHERE step = 's4') = (SELECT batches FROM ev_snap WHERE step = 's3'),
    (SELECT batches FROM ev_snap WHERE step = 's5') > (SELECT batches FROM ev_snap WHERE step = 's4');

-- A,B,C,B with a two-group limit: emitting both A and B would miss the B,C,B window.
CREATE TABLE t_slide (id UInt64, g UInt64) ENGINE = ${local_mt_engine} ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 1, max_row_mask_typed_set_union_groups = 2,
         count_affected_rows_in_mutations = 1;
INSERT INTO t_slide SELECT number, number % 4 FROM numbers(12);
ALTER TABLE t_slide
    UPDATE _row_exists = 0 WHERE g = 0 AND id IN (0, 100),
    UPDATE _row_exists = 0 WHERE g = 1 AND id IN (1, 101),
    UPDATE _row_exists = 0 WHERE g = 2 AND id IN (2, 102),
    UPDATE _row_exists = 0 WHERE g = 1 AND id IN (1, 5, 9)
    SETTINGS mutations_sync = 2;
SELECT 'sliding_window',
    (SELECT groupArray(id) FROM (SELECT id FROM t_slide ORDER BY id)),
    (SELECT groupArray(affected_rows) FROM system.mutations WHERE database = currentDatabase() AND table = 't_slide'),
    sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches') - (SELECT batches FROM ev_snap WHERE step = 's5')
FROM system.events;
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
