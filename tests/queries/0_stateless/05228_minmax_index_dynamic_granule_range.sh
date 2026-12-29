#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# CREATE, ALTER and a full-definition ATTACH refuse a minmax index over Dynamic, so the only way to
# reach the read side is a definition loaded from stored metadata, which skips index validation:
# server startup or a short ATTACH. That is how tables created before the validator grew its nested
# check still load today. Reproduce it with clickhouse-local over a persistent path: create the tables
# with a placeholder index over `k`, retarget the index in the stored metadata, and load them again.
#
# Auto statistics can drop a whole part before any skip index is read, which would make the
# assertions below measure something other than the skip index.
#
# Every table pins index_granularity, index_granularity_bytes and min_bytes_for_wide_part in its
# DDL so the granule counts asserted through EXPLAIN are stable, and orders by tuple() so the
# primary key never prunes. 64 rows give 16 granules.
#
# 'granule' rows evaluate the index one granule at a time, 'batched' rows allow the batched evaluation
# for parts of any size, 'on data read' rows evaluate it while reading.

DATA_PATH="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_PATH}"
mkdir -p "${DATA_PATH}"
trap 'rm -rf "${DATA_PATH}"' EXIT

LOCAL="$CLICKHOUSE_LOCAL --path ${DATA_PATH}"
TABLE_SETTINGS="SETTINGS index_granularity = 4, index_granularity_bytes = 0, min_bytes_for_wide_part = 0"
BATCHED="secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, minmax_index_bulk_filtering_min_granules = 0, use_skip_indexes_on_data_read = 0"

$LOCAL --multiquery -q "
CREATE DATABASE d;
CREATE TABLE d.t_dyn (k UInt64, d Dynamic, INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
CREATE TABLE d.t_dyn_null (k UInt64, d Dynamic, INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
CREATE TABLE d.t_arr (k UInt64, d Array(Dynamic), INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
CREATE TABLE d.t_tup (k UInt64, d Tuple(Array(Dynamic)), INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
CREATE TABLE d.t_map (k UInt64, d Map(String, Dynamic), INDEX idx k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
-- The flagged column is FIRST so a read that skipped its bounds instead of consuming them would take
-- u's bounds out of d's bytes: both bounds of every column go consecutively into one stream.
CREATE TABLE d.t_multi (k UInt64, d Dynamic, u UInt64, INDEX idx (k, u) TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
"

for table in t_dyn t_dyn_null t_arr t_tup t_map t_multi
do
    sed -i -e 's/INDEX idx k TYPE/INDEX idx d TYPE/' -e 's/INDEX idx (k, u) TYPE/INDEX idx (d, u) TYPE/' "${DATA_PATH}/metadata/d/${table}.sql"
done

$LOCAL --multiquery -q "
SET use_statistics_for_part_pruning = 0;
USE d;

INSERT INTO t_dyn SELECT number, number FROM numbers(64);
INSERT INTO t_dyn_null SELECT number, if(number % 2 = 0, NULL, number) FROM numbers(64);
INSERT INTO t_arr SELECT number, [number::Dynamic] FROM numbers(64);
INSERT INTO t_tup SELECT number, tuple([number::Dynamic]) FROM numbers(64);
INSERT INTO t_map SELECT number, map('a', number::Dynamic) FROM numbers(64);
INSERT INTO t_multi SELECT number, number, number FROM numbers(64);

CREATE TABLE t_uint (k UInt64, u UInt64, INDEX idx u TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
INSERT INTO t_uint SELECT number, number FROM numbers(64);

CREATE TABLE t_nullable (k UInt64, n Nullable(UInt64), INDEX idx n TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() ${TABLE_SETTINGS};
INSERT INTO t_nullable SELECT number, if(number % 2 = 0, NULL, number) FROM numbers(64);

SELECT '-- 1. Dynamic column, equality atom';
SELECT 'no index      ', count() FROM t_dyn WHERE d = 3 SETTINGS use_skip_indexes = 0;
SELECT 'granule       ', count() FROM t_dyn WHERE d = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'batched       ', count() FROM t_dyn WHERE d = 3 SETTINGS use_skip_indexes = 1, ${BATCHED};
SELECT 'granules 16/16', count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_dyn WHERE d = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0) WHERE explain LIKE '%Granules: 16/16%';

SELECT '-- 2. Dynamic column, range atom';
SELECT 'no index      ', count() FROM t_dyn WHERE d > 10 SETTINGS use_skip_indexes = 0;
SELECT 'granule       ', count() FROM t_dyn WHERE d > 10
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;

SELECT '-- 3. Dynamic column holding NULLs. IS NOT NULL loses rows; IS NULL never did, and must not start';
SELECT 'not null no idx', count() FROM t_dyn_null WHERE d IS NOT NULL SETTINGS use_skip_indexes = 0;
SELECT 'not null granul', count() FROM t_dyn_null WHERE d IS NOT NULL
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'is null no idx ', count() FROM t_dyn_null WHERE d IS NULL SETTINGS use_skip_indexes = 0;
SELECT 'is null granule', count() FROM t_dyn_null WHERE d IS NULL
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;

SELECT '-- 4. Nested Dynamic in an Array, a Tuple and a Map';
SELECT 'array no index', count() FROM t_arr WHERE d >= [0::Dynamic] SETTINGS use_skip_indexes = 0;
SELECT 'array granule ', count() FROM t_arr WHERE d >= [0::Dynamic]
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'tuple no index', count() FROM t_tup WHERE d >= tuple([0::Dynamic]) SETTINGS use_skip_indexes = 0;
SELECT 'tuple granule ', count() FROM t_tup WHERE d >= tuple([0::Dynamic])
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'map no index  ', count() FROM t_map WHERE d >= map('a', 0::Dynamic) SETTINGS use_skip_indexes = 0;
SELECT 'map granule   ', count() FROM t_map WHERE d >= map('a', 0::Dynamic)
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;

-- 'd kept' / 'd granules 16/16' are the defect rows of this case; 'u prunes' / 'u granules 1/16' hold on an
-- unfixed server too and are decode-integrity controls for the stream u's bounds are read from.
SELECT '-- 5. Multi-column index, flagged column first';
SELECT 'no index        ', count() FROM t_multi WHERE u = 3 SETTINGS use_skip_indexes = 0;
SELECT 'u prunes        ', count() FROM t_multi WHERE u = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'u granules 1/16 ', count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_multi WHERE u = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0) WHERE explain LIKE '%Granules: 1/16%';
SELECT 'd kept          ', count() FROM t_multi WHERE d = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'd granules 16/16', count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_multi WHERE d = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0) WHERE explain LIKE '%Granules: 16/16%';

SELECT '-- 6. Dynamic column on the data-read path';
SELECT 'no index      ', count() FROM t_dyn WHERE d = 3 SETTINGS use_skip_indexes = 0;
SELECT 'on data read  ', count() FROM t_dyn WHERE d = 3
    SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;

SELECT '-- 7. Control: UInt64 must still prune';
SELECT 'no index      ', count() FROM t_uint WHERE u = 3 SETTINGS use_skip_indexes = 0;
SELECT 'granule       ', count() FROM t_uint WHERE u = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'granules 1/16 ', count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_uint WHERE u = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0) WHERE explain LIKE '%Granules: 1/16%';

SELECT '-- 8. Control: Nullable(UInt64) must still prune and still keep NULLs';
SELECT 'no index      ', count() FROM t_nullable WHERE n = 3 SETTINGS use_skip_indexes = 0;
SELECT 'granule       ', count() FROM t_nullable WHERE n = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'granules 1/16 ', count() FROM (EXPLAIN indexes = 1 SELECT count() FROM t_nullable WHERE n = 3
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0) WHERE explain LIKE '%Granules: 1/16%';
SELECT 'no index null ', count() FROM t_nullable WHERE n IS NULL SETTINGS use_skip_indexes = 0;
SELECT 'granule null  ', count() FROM t_nullable WHERE n IS NULL
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;

-- Paths without a declared type are Dynamic. Each index granule merges the bounds of two marks, so both
-- the granule and the batched evaluation would lose the row with 1.5.
SELECT '-- 9. JSON, allowed with allow_minmax_index_for_json';
CREATE TABLE t_json (k UInt64, j JSON, INDEX idx j TYPE minmax GRANULARITY 2)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 2, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, allow_minmax_index_for_json = 1;
INSERT INTO t_json VALUES (1, '{\"a\":5}'), (2, '{\"a\":6}'), (3, '{\"a\":1.5}'), (4, '{\"a\":7}');
SELECT 'no index      ', count() FROM t_json WHERE j = '{\"a\":1.5}'::JSON SETTINGS use_skip_indexes = 0;
SELECT 'granule       ', count() FROM t_json WHERE j = '{\"a\":1.5}'::JSON
    SETTINGS use_skip_indexes = 1, secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0;
SELECT 'batched       ', count() FROM t_json WHERE j = '{\"a\":1.5}'::JSON SETTINGS use_skip_indexes = 1, ${BATCHED};
SELECT 'on data read  ', count() FROM t_json WHERE j = '{\"a\":1.5}'::JSON
    SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;

SELECT '-- 10. Control: CREATE still refuses these types';
CREATE TABLE t_reject (d Dynamic, INDEX idx d TYPE minmax) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_reject (d Array(Dynamic), INDEX idx d TYPE minmax) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_reject (d Variant(UInt64, String), INDEX idx d TYPE minmax) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_reject (d JSON(a Dynamic), INDEX idx d TYPE minmax) ENGINE = MergeTree ORDER BY tuple()
SETTINGS allow_minmax_index_for_json = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_reject (d JSON(a Variant(UInt64, String)), INDEX idx d TYPE minmax) ENGINE = MergeTree ORDER BY tuple()
SETTINGS allow_minmax_index_for_json = 1; -- { serverError BAD_ARGUMENTS }
"
