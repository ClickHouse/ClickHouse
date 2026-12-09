-- A retried insert must be deduplicated in the target of a materialized view when an `ALTER` of the view
-- ran between the two attempts. The deduplication token includes the id of the view: it used the name of
-- the view before the `ALTER` and its UUID after, so the target wrote the retry again.

DROP TABLE IF EXISTS mv_dedup_view_id;
DROP TABLE IF EXISTS dst_dedup_view_id;
DROP TABLE IF EXISTS src_dedup_view_id;

CREATE TABLE src_dedup_view_id (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE dst_dedup_view_id (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS non_replicated_deduplication_window = 1000;
CREATE MATERIALIZED VIEW mv_dedup_view_id TO dst_dedup_view_id AS SELECT k FROM src_dedup_view_id;

SET insert_deduplicate = 1;
SET deduplicate_blocks_in_dependent_materialized_views = 1;

INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch' SELECT number FROM numbers(10);
ALTER TABLE mv_dedup_view_id MODIFY COMMENT 'changes nothing in the query of the view';
INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch' SELECT number FROM numbers(10);

SELECT count() FROM src_dedup_view_id;
SELECT count() FROM dst_dedup_view_id;

DROP TABLE mv_dedup_view_id;
DROP TABLE dst_dedup_view_id;
DROP TABLE src_dedup_view_id;
