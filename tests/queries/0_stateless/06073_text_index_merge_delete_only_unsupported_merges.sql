-- Merges that do more than drop rows keep rebuilding text indexes and projections with `_part_offset`
-- when `merge_text_indexes_and_projections_on_delete_only_merges` is enabled: `SummingMergeTree`, `AggregatingMergeTree`
-- and `CoalescingMergeTree` synthesize rows, patch parts rewrite values and a `GROUP BY` TTL aggregates rows.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET enable_analyzer = 1;
-- Queries with `force_data_skipping_indices` must not be analyzed for reading from the projections.
SET optimize_use_projections = 0;

DROP TABLE IF EXISTS t_unsupported_summing;
DROP TABLE IF EXISTS t_unsupported_aggregating;
DROP TABLE IF EXISTS t_unsupported_coalescing;

CREATE TABLE t_unsupported_summing
(
    id UInt64,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = SummingMergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE t_unsupported_aggregating AS t_unsupported_summing
ENGINE = AggregatingMergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE t_unsupported_coalescing AS t_unsupported_summing
ENGINE = CoalescingMergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

-- Every third row of the first insert is combined with a row of the second insert.
INSERT INTO t_unsupported_summing SELECT number, number, 'first row' || toString(number) FROM numbers(3000);
INSERT INTO t_unsupported_summing SELECT number, 1, 'second row' || toString(number) FROM numbers(0, 3000, 3);
INSERT INTO t_unsupported_aggregating SELECT number, number, 'first row' || toString(number) FROM numbers(3000);
INSERT INTO t_unsupported_aggregating SELECT number, 1, 'second row' || toString(number) FROM numbers(0, 3000, 3);
INSERT INTO t_unsupported_coalescing SELECT number, number, 'first row' || toString(number) FROM numbers(3000);
INSERT INTO t_unsupported_coalescing SELECT number, 1, 'second row' || toString(number) FROM numbers(0, 3000, 3);

OPTIMIZE TABLE t_unsupported_summing FINAL;
OPTIMIZE TABLE t_unsupported_aggregating FINAL;
OPTIMIZE TABLE t_unsupported_coalescing FINAL;

-- Rows, whether the row ids of the index match the data, and the number of projection rows that point to their parent rows.
SELECT 'SummingMergeTree', (SELECT count() FROM t_unsupported_summing),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_unsupported_summing, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_unsupported_summing)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_unsupported_summing l JOIN mergeTreeProjection(currentDatabase(), t_unsupported_summing, p) r USING (id));

SELECT 'AggregatingMergeTree', (SELECT count() FROM t_unsupported_aggregating),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_unsupported_aggregating, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_unsupported_aggregating)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_unsupported_aggregating l JOIN mergeTreeProjection(currentDatabase(), t_unsupported_aggregating, p) r USING (id));

SELECT 'CoalescingMergeTree', (SELECT count() FROM t_unsupported_coalescing),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_unsupported_coalescing, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_unsupported_coalescing)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_unsupported_coalescing l JOIN mergeTreeProjection(currentDatabase(), t_unsupported_coalescing, p) r USING (id));

SELECT sum(v) FROM t_unsupported_summing;
SELECT count() FROM t_unsupported_summing WHERE hasToken(text, 'row2997') SETTINGS force_data_skipping_indices = 'idx_text';

-- A merge that applies patch parts of a lightweight update.
DROP TABLE IF EXISTS t_unsupported_patches;

CREATE TABLE t_unsupported_patches
(
    id UInt64,
    version UInt64,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = ReplacingMergeTree(version) ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild',
    enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_unsupported_patches SELECT number, 1, number, 'old row' || toString(number) FROM numbers(3000);
INSERT INTO t_unsupported_patches SELECT number, 2, number, 'new row' || toString(number) FROM numbers(0, 3000, 3);

UPDATE t_unsupported_patches SET text = 'patched row' || toString(id) WHERE id % 7 = 0;

SELECT 'has patch parts', count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_unsupported_patches' AND active AND startsWith(name, 'patch');

OPTIMIZE TABLE t_unsupported_patches FINAL;

SELECT 'patch parts', (SELECT count() FROM t_unsupported_patches),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_unsupported_patches, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_unsupported_patches)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_unsupported_patches l JOIN mergeTreeProjection(currentDatabase(), t_unsupported_patches, p) r USING (id));

SELECT count() FROM t_unsupported_patches WHERE hasToken(text, 'patched') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_unsupported_patches WHERE hasToken(text, 'old') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_unsupported_patches WHERE hasToken(text, 'new') SETTINGS force_data_skipping_indices = 'idx_text';

-- A merge that aggregates expired rows by a `GROUP BY` TTL.
DROP TABLE IF EXISTS t_unsupported_group_by_ttl;

CREATE TABLE t_unsupported_group_by_ttl
(
    g UInt64,
    id UInt64,
    d DateTime,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY (g, id)
TTL d GROUP BY g SET id = max(id), text = max(text)
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1;

INSERT INTO t_unsupported_group_by_ttl SELECT number % 100, number, if(number % 100 < 50, toDateTime('2001-01-01 00:00:00'), toDateTime('2101-01-01 00:00:00')), 'first row' || toString(number) FROM numbers(3000);
INSERT INTO t_unsupported_group_by_ttl SELECT number % 100, number, if(number % 100 < 50, toDateTime('2001-01-01 00:00:00'), toDateTime('2101-01-01 00:00:00')), 'second row' || toString(number) FROM numbers(3000, 3000);

OPTIMIZE TABLE t_unsupported_group_by_ttl FINAL;

SELECT 'GROUP BY TTL', (SELECT count() FROM t_unsupported_group_by_ttl),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_unsupported_group_by_ttl, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_unsupported_group_by_ttl));

SELECT count() FROM t_unsupported_group_by_ttl WHERE hasToken(text, 'first') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_unsupported_group_by_ttl WHERE hasToken(text, 'second') SETTINGS force_data_skipping_indices = 'idx_text';

SYSTEM FLUSH LOGS part_log;

SELECT 'text indexes merged, rebuilt; projections merged, rebuilt';
SELECT table, ProfileEvents['MergedTextIndexes'], ProfileEvents['RebuiltTextIndexes'], ProfileEvents['MergedProjections'], ProfileEvents['RebuiltProjections']
FROM system.part_log
WHERE database = currentDatabase() AND table LIKE 't_unsupported_%' AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj' AND NOT startsWith(part_name, 'patch')
ORDER BY table;

DROP TABLE t_unsupported_summing;
DROP TABLE t_unsupported_aggregating;
DROP TABLE t_unsupported_coalescing;
DROP TABLE t_unsupported_patches;
DROP TABLE t_unsupported_group_by_ttl;
