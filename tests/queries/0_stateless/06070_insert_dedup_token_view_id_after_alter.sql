-- The deduplication token of a block written by a materialized view includes the id of the view.
-- The view dependency graph holds a view without its UUID after the view is created or loaded,
-- and with its UUID after an `ALTER` of the view. The token used the UUID when it was there and
-- the name otherwise. So when an `ALTER` or a reload of the view happened between two attempts of
-- the same insert, the target of the view did not deduplicate the retry, while the tables before
-- the view did.

DROP TABLE IF EXISTS mv_roll_dedup_view_id;
DROP TABLE IF EXISTS mv_raw_dedup_view_id;
DROP TABLE IF EXISTS roll_dedup_view_id;
DROP TABLE IF EXISTS raw_dedup_view_id;
DROP TABLE IF EXISTS src_dedup_view_id;

CREATE TABLE src_dedup_view_id (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE raw_dedup_view_id (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE roll_dedup_view_id (k UInt64, c UInt64) ENGINE = SummingMergeTree ORDER BY k
    SETTINGS non_replicated_deduplication_window = 1000;

CREATE MATERIALIZED VIEW mv_raw_dedup_view_id TO raw_dedup_view_id AS
    SELECT k, v FROM src_dedup_view_id;
CREATE MATERIALIZED VIEW mv_roll_dedup_view_id TO roll_dedup_view_id AS
    SELECT k % 7 AS k, count() AS c FROM raw_dedup_view_id GROUP BY k;

SET insert_deduplicate = 1;
SET deduplicate_blocks_in_dependent_materialized_views = 1;

INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch-1' SELECT number, number FROM numbers(100);
SELECT 'first attempt', (SELECT count() FROM src_dedup_view_id), (SELECT count() FROM raw_dedup_view_id), (SELECT sum(c) FROM roll_dedup_view_id);

-- The view is held with its UUID from now on.
ALTER TABLE mv_roll_dedup_view_id MODIFY COMMENT 'changes nothing in the query of the view';

INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch-1' SELECT number, number FROM numbers(100);
SELECT 'retry after ALTER', (SELECT count() FROM src_dedup_view_id), (SELECT count() FROM raw_dedup_view_id), (SELECT sum(c) FROM roll_dedup_view_id);

-- The reverse: the first attempt runs after the `ALTER`, and the retry after the view is loaded again,
-- as a server restart does. The view is then held without its UUID.
INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch-2' SELECT number, number FROM numbers(100);

DETACH TABLE mv_roll_dedup_view_id;
ATTACH TABLE mv_roll_dedup_view_id;

INSERT INTO src_dedup_view_id SETTINGS insert_deduplication_token = 'batch-2' SELECT number, number FROM numbers(100);
SELECT 'retry after reload', (SELECT count() FROM src_dedup_view_id), (SELECT count() FROM raw_dedup_view_id), (SELECT sum(c) FROM roll_dedup_view_id);

DROP TABLE mv_roll_dedup_view_id;
DROP TABLE mv_raw_dedup_view_id;
DROP TABLE roll_dedup_view_id;
DROP TABLE raw_dedup_view_id;
DROP TABLE src_dedup_view_id;
