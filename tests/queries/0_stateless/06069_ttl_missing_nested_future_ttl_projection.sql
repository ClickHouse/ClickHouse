SET flatten_nested = 1;
SET materialize_ttl_after_modify = 0;

DROP TABLE IF EXISTS ttl_nested_future_projection_wide;
CREATE TABLE ttl_nested_future_projection_wide (id UInt64, ts DateTime)
ENGINE = MergeTree ORDER BY id TTL ts + INTERVAL 1 DAY
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO ttl_nested_future_projection_wide VALUES (0, '2099-01-01');
INSERT INTO ttl_nested_future_projection_wide VALUES (1, '2099-01-01');
ALTER TABLE ttl_nested_future_projection_wide ADD COLUMN n.a Array(UInt64) DEFAULT [1, 2];
ALTER TABLE ttl_nested_future_projection_wide ADD COLUMN n.d Array(UInt8);
ALTER TABLE ttl_nested_future_projection_wide ADD PROJECTION p (SELECT id, length(n.d) AS len ORDER BY id);
OPTIMIZE TABLE ttl_nested_future_projection_wide FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT sum(length(n.d)) FROM ttl_nested_future_projection_wide SETTINGS optimize_use_projections = 0;
SELECT sum(length(n.d)) FROM ttl_nested_future_projection_wide
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE ttl_nested_future_projection_wide;

DROP TABLE IF EXISTS ttl_nested_future_projection_compact;
CREATE TABLE ttl_nested_future_projection_compact (id UInt64, ts DateTime)
ENGINE = MergeTree ORDER BY id TTL ts + INTERVAL 1 DAY
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000,
    max_bytes_to_merge_at_max_space_in_pool = 1, enable_vertical_merge_algorithm = 0;
INSERT INTO ttl_nested_future_projection_compact VALUES (0, '2099-01-01');
INSERT INTO ttl_nested_future_projection_compact VALUES (1, '2099-01-01');
ALTER TABLE ttl_nested_future_projection_compact ADD COLUMN n.a Array(UInt64) DEFAULT [1, 2];
ALTER TABLE ttl_nested_future_projection_compact ADD COLUMN n.d Array(UInt8);
ALTER TABLE ttl_nested_future_projection_compact ADD PROJECTION p (SELECT id, length(n.d) AS len ORDER BY id);
OPTIMIZE TABLE ttl_nested_future_projection_compact FINAL SETTINGS optimize_throw_if_noop = 1;
SELECT sum(length(n.d)) FROM ttl_nested_future_projection_compact SETTINGS optimize_use_projections = 0;
SELECT sum(length(n.d)) FROM ttl_nested_future_projection_compact
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE ttl_nested_future_projection_compact;
