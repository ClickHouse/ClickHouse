-- A retried `INSERT` is deduplicated in the target table of a materialized view whatever DDL queries ran for
-- the view between the attempts.
--
-- The deduplication token names the view by the id that the view dependency graph has for it. The graph had
-- the name of the view after `CREATE`, `RENAME`, `ATTACH` and a server restart, but its UUID after `ALTER`.
-- So the token changed with the last DDL query of the view, and the target table wrote the retry again.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;

CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS non_replicated_deduplication_window = 1000;
CREATE TABLE dst (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS non_replicated_deduplication_window = 1000;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT k FROM src;

SET deduplicate_insert = 'enable';
SET deduplicate_blocks_in_dependent_materialized_views = 1;

-- The first attempts: one with a token of the user, another with the hash of the data.
INSERT INTO src SETTINGS insert_deduplication_token = 'batch1' SELECT number FROM numbers(10);
INSERT INTO src VALUES (100), (101), (102);
SELECT 'after CREATE', (SELECT count() FROM src), (SELECT count() FROM dst);

-- `ALTER` adds the view to the graph again, and unlike the other queries, it has the UUID of the view at hand.
ALTER TABLE mv MODIFY COMMENT 'it changes nothing in the query of the view';
INSERT INTO src SETTINGS insert_deduplication_token = 'batch1' SELECT number FROM numbers(10);
INSERT INTO src VALUES (100), (101), (102);
SELECT 'after ALTER MODIFY COMMENT', (SELECT count() FROM src), (SELECT count() FROM dst);

-- The other direction: the first attempts are after `ALTER`, the retries are after `RENAME`.
INSERT INTO src SETTINGS insert_deduplication_token = 'batch2' SELECT number FROM numbers(10, 10);
INSERT INTO src VALUES (200), (201), (202);
SELECT 'new data after ALTER', (SELECT count() FROM src), (SELECT count() FROM dst);

RENAME TABLE mv TO mv_renamed;
RENAME TABLE mv_renamed TO mv;
INSERT INTO src SETTINGS insert_deduplication_token = 'batch1' SELECT number FROM numbers(10);
INSERT INTO src VALUES (100), (101), (102);
INSERT INTO src SETTINGS insert_deduplication_token = 'batch2' SELECT number FROM numbers(10, 10);
INSERT INTO src VALUES (200), (201), (202);
SELECT 'after RENAME there and back', (SELECT count() FROM src), (SELECT count() FROM dst);

ALTER TABLE mv MODIFY QUERY SELECT k FROM src;
INSERT INTO src SETTINGS insert_deduplication_token = 'batch1' SELECT number FROM numbers(10);
INSERT INTO src VALUES (100), (101), (102);
INSERT INTO src SETTINGS insert_deduplication_token = 'batch2' SELECT number FROM numbers(10, 10);
INSERT INTO src VALUES (200), (201), (202);
SELECT 'after ALTER MODIFY QUERY', (SELECT count() FROM src), (SELECT count() FROM dst);

-- The view still gets new data.
INSERT INTO src SETTINGS insert_deduplication_token = 'batch3' SELECT number FROM numbers(20, 10);
SELECT 'new data at the end', (SELECT count() FROM src), (SELECT count() FROM dst);

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE src;
