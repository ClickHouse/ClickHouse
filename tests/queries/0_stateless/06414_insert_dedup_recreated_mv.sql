-- Tags: no-ordinary-database
-- Dropping and re-creating a materialized view under the same name must not make
-- the new view lose rows to insert deduplication.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;
CREATE TABLE dst (tag String, x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;

SET deduplicate_insert = 'enable';
SET deduplicate_blocks_in_dependent_materialized_views = 1;

-- Data-hash deduplication
CREATE MATERIALIZED VIEW mv TO dst AS SELECT 'a' AS tag, x FROM src;
INSERT INTO src VALUES (1), (2);

DROP TABLE mv;
TRUNCATE TABLE src;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT 'b' AS tag, x FROM src;
INSERT INTO src VALUES (1), (2);

SELECT 'data hash', (SELECT count() FROM src), (SELECT arraySort(groupArray((tag, x))) FROM dst);

-- Same view still deduplicates retries
INSERT INTO src VALUES (1), (2);
SELECT 'data hash retry', (SELECT count() FROM src), (SELECT arraySort(groupArray((tag, x))) FROM dst);

-- User deduplication token
TRUNCATE TABLE src;
TRUNCATE TABLE dst;
DROP TABLE mv;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT 'c' AS tag, x FROM src;
INSERT INTO src SETTINGS insert_deduplication_token = 'tok1' VALUES (10), (20);

DROP TABLE mv;
TRUNCATE TABLE src;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT 'd' AS tag, x FROM src;
INSERT INTO src SETTINGS insert_deduplication_token = 'tok1' VALUES (10), (20);

SELECT 'user token', (SELECT count() FROM src), (SELECT arraySort(groupArray((tag, x))) FROM dst);

-- Same view still deduplicates retried user token
INSERT INTO src SETTINGS insert_deduplication_token = 'tok1' VALUES (10), (20);
SELECT 'user token retry', (SELECT count() FROM src), (SELECT arraySort(groupArray((tag, x))) FROM dst);

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE src;
