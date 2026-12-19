-- Tags: zookeeper

-- `ReplicatedReplacingMergeTree`: a merge that only drops rows merges text indexes and projections with `_part_offset`,
-- and a replica with `merge_text_indexes_and_projections_on_delete_only_merges` disabled ends up with the same data.

SET use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0;
SET enable_analyzer = 1;
-- Queries with `force_data_skipping_indices` must not be analyzed for reading from the projections.
SET optimize_use_projections = 0;

DROP TABLE IF EXISTS t_replicated_r1 SYNC;
DROP TABLE IF EXISTS t_replicated_r2 SYNC;

CREATE TABLE t_replicated_r1
(
    id UInt64,
    version UInt64,
    v UInt64,
    text String,
    INDEX idx_text (text) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1) GRANULARITY 1,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t_replicated', 'r1', version) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE t_replicated_r2 AS t_replicated_r1
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t_replicated', 'r2', version) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_replicated_r1 SELECT number, 1, number * 7, concat('old row', toString(number), ' tail') FROM numbers(10000);
INSERT INTO t_replicated_r1 SELECT number, 2, number * 7 + 1, concat('new row', toString(number), ' tail') FROM numbers(0, 10000, 3);

SYSTEM SYNC REPLICA t_replicated_r2;
OPTIMIZE TABLE t_replicated_r1 FINAL;
SYSTEM SYNC REPLICA t_replicated_r2;

-- Rows, whether the row ids of the index match the data, and the number of projection rows that match their parent rows.
SELECT 'first replica', (SELECT count() FROM t_replicated_r1),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_r1, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_replicated_r1)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_replicated_r1 l JOIN mergeTreeProjection(currentDatabase(), t_replicated_r1, p) r USING (id));

SELECT 'second replica', (SELECT count() FROM t_replicated_r2),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_r2, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_replicated_r2)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_replicated_r2 l JOIN mergeTreeProjection(currentDatabase(), t_replicated_r2, p) r USING (id));

SELECT count() FROM t_replicated_r1 WHERE hasToken(text, 'old') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_replicated_r2 WHERE hasToken(text, 'old') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_replicated_r2 WHERE hasPhrase(text, 'new row9999') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_replicated_r2 WHERE hasPhrase(text, 'old row9999') SETTINGS force_data_skipping_indices = 'idx_text';

SYSTEM FLUSH LOGS part_log;

-- Either replica can merge the parts itself or fetch the merged part from the other one.
SELECT 'text indexes merged, rebuilt; projections merged, rebuilt';
SELECT sum(ProfileEvents['MergedTextIndexes']) > 0, sum(ProfileEvents['RebuiltTextIndexes']), sum(ProfileEvents['MergedProjections']) > 0, sum(ProfileEvents['RebuiltProjections'])
FROM system.part_log
WHERE database = currentDatabase() AND table IN ('t_replicated_r1', 't_replicated_r2') AND event_type = 'MergeParts' AND error = 0 AND part_name NOT LIKE '%.proj';

-- Replicas with different values of the setting.
DROP TABLE IF EXISTS t_replicated_mixed_r1 SYNC;
DROP TABLE IF EXISTS t_replicated_mixed_r2 SYNC;

CREATE TABLE t_replicated_mixed_r1 AS t_replicated_r1
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t_replicated_mixed', 'r1', version) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 1, deduplicate_merge_projection_mode = 'rebuild';

CREATE TABLE t_replicated_mixed_r2 AS t_replicated_r1
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t_replicated_mixed', 'r2', version) ORDER BY id
SETTINGS index_granularity = 128, allow_experimental_text_index_phrase_search = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    merge_text_indexes_and_projections_on_delete_only_merges = 0, deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_replicated_mixed_r1 SELECT number, 1, number * 7, concat('old row', toString(number), ' tail') FROM numbers(10000);
INSERT INTO t_replicated_mixed_r2 SELECT number, 2, number * 7 + 1, concat('new row', toString(number), ' tail') FROM numbers(0, 10000, 3);

SYSTEM SYNC REPLICA t_replicated_mixed_r1;
SYSTEM SYNC REPLICA t_replicated_mixed_r2;
OPTIMIZE TABLE t_replicated_mixed_r1 FINAL;
SYSTEM SYNC REPLICA t_replicated_mixed_r2;

SELECT 'first replica', (SELECT count() FROM t_replicated_mixed_r1),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_mixed_r1, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_replicated_mixed_r1)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_replicated_mixed_r1 l JOIN mergeTreeProjection(currentDatabase(), t_replicated_mixed_r1, p) r USING (id));

SELECT 'second replica', (SELECT count() FROM t_replicated_mixed_r2),
    (SELECT (count(), sum(cityHash64(token, row_id))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_mixed_r2, idx_text))
    = (SELECT (count(), sum(cityHash64(token, _part_offset))) FROM (SELECT arrayJoin(arrayDistinct(splitByNonAlpha(text))) AS token, _part_offset FROM t_replicated_mixed_r2)),
    (SELECT sum(l._part_offset = r._parent_part_offset AND l.v = r.v) FROM t_replicated_mixed_r2 l JOIN mergeTreeProjection(currentDatabase(), t_replicated_mixed_r2, p) r USING (id));

SELECT 'replicas have equal text indexes and projections';
SELECT
    (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_mixed_r1, idx_text))
    = (SELECT (count(), sum(cityHash64(token, cardinality, num_posting_blocks, has_embedded_postings, has_raw_postings, has_compressed_postings, row_id, positions))) FROM mergeTreeTextIndex(currentDatabase(), t_replicated_mixed_r2, idx_text)),
    (SELECT (count(), sum(cityHash64(id, v, _parent_part_offset))) FROM mergeTreeProjection(currentDatabase(), t_replicated_mixed_r1, p))
    = (SELECT (count(), sum(cityHash64(id, v, _parent_part_offset))) FROM mergeTreeProjection(currentDatabase(), t_replicated_mixed_r2, p));

SELECT count() FROM t_replicated_mixed_r1 WHERE hasPhrase(text, 'new row9999') SETTINGS force_data_skipping_indices = 'idx_text';
SELECT count() FROM t_replicated_mixed_r2 WHERE hasPhrase(text, 'new row9999') SETTINGS force_data_skipping_indices = 'idx_text';

DROP TABLE t_replicated_r1 SYNC;
DROP TABLE t_replicated_r2 SYNC;
DROP TABLE t_replicated_mixed_r1 SYNC;
DROP TABLE t_replicated_mixed_r2 SYNC;
