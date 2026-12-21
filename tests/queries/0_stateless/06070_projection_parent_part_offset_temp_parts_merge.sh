#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A projection with `_part_offset` rebuilt for a part with more rows than `min_insert_block_size_rows` is written
# as several temporary projection parts, which are then merged. Their `_parent_part_offset` already points to the
# new parent part and must be kept as is, while projection parts of different parent parts are shifted or remapped.
# Background merges and mutations of the server do not take query settings, but those of clickhouse-local run with
# its global settings, so a low `min_insert_block_size_rows` is set there.
${CLICKHOUSE_LOCAL} --min_insert_block_size_rows 1000 --min_insert_block_size_bytes 0 --multiquery "
SET enable_analyzer = 1, mutations_sync = 2;

-- MATERIALIZE PROJECTION rebuilds the projection of one part.
CREATE TABLE t_mutation (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 128;
INSERT INTO t_mutation SELECT number, number % 13 FROM numbers(10000);
ALTER TABLE t_mutation ADD PROJECTION p (SELECT a, b, _part_offset ORDER BY b);
ALTER TABLE t_mutation MATERIALIZE PROJECTION p;

SELECT 'mutation', sum(l._part_offset = r._parent_part_offset), count()
FROM t_mutation l JOIN mergeTreeProjection(currentDatabase(), t_mutation, p) r USING (a)
SETTINGS optimize_use_projections = 0;

-- A merge that deduplicates rows rebuilds the projection.
CREATE TABLE t_merge (a UInt32, b UInt32, PROJECTION p (SELECT a, b, _part_offset ORDER BY b))
ENGINE = ReplacingMergeTree ORDER BY a SETTINGS index_granularity = 128, deduplicate_merge_projection_mode = 'rebuild';
INSERT INTO t_merge SELECT number, number % 13 FROM numbers(10000);
INSERT INTO t_merge SELECT number, number % 7 FROM numbers(5000);
OPTIMIZE TABLE t_merge FINAL;

SELECT 'merge', sum(l._part_offset = r._parent_part_offset), count()
FROM t_merge l JOIN mergeTreeProjection(currentDatabase(), t_merge, p) r USING (a)
SETTINGS optimize_use_projections = 0;

-- Without a sorting key the merge concatenates the parent parts and the projection parts are shifted.
CREATE TABLE t_no_key (a UInt32, b UInt32, PROJECTION p (SELECT a, b, _part_offset ORDER BY b))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128;
INSERT INTO t_no_key SELECT number, number % 13 FROM numbers(5000);
INSERT INTO t_no_key SELECT number + 5000, number % 13 FROM numbers(5000);
OPTIMIZE TABLE t_no_key FINAL;

SELECT 'no sorting key merge', sum(l._part_offset = r._parent_part_offset), count()
FROM t_no_key l JOIN mergeTreeProjection(currentDatabase(), t_no_key, p) r USING (a)
SETTINGS optimize_use_projections = 0;

-- A lightweight delete rebuilds the projection, and so does a merge without a sorting key that drops rows.
ALTER TABLE t_no_key MODIFY SETTING lightweight_mutation_projection_mode = 'rebuild';
DELETE FROM t_no_key WHERE a % 7 = 0;

SELECT 'no sorting key delete', sum(l._part_offset = r._parent_part_offset), count()
FROM t_no_key l JOIN mergeTreeProjection(currentDatabase(), t_no_key, p) r USING (a)
SETTINGS optimize_use_projections = 0;

OPTIMIZE TABLE t_no_key FINAL;

SELECT 'no sorting key merge with drops', sum(l._part_offset = r._parent_part_offset), count()
FROM t_no_key l JOIN mergeTreeProjection(currentDatabase(), t_no_key, p) r USING (a)
SETTINGS optimize_use_projections = 0;
"
