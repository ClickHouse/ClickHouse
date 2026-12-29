SET enable_elasticsearch = 1;

DROP TABLE IF EXISTS es;
CREATE TABLE es ENGINE = Elasticsearch('http://localhost:1', 'idx');

SELECT 'plain key', trimBoth(explain) FROM (EXPLAIN SELECT document.a.b FROM es) WHERE explain LIKE '%Source:%';
SELECT 'trailing space', trimBoth(explain) FROM (EXPLAIN SELECT document.a.`b ` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'leading space', trimBoth(explain) FROM (EXPLAIN SELECT document.a.` b` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'empty key', trimBoth(explain) FROM (EXPLAIN SELECT document.`a..b` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'trailing dot', trimBoth(explain) FROM (EXPLAIN SELECT document.`a.` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'backslash', trimBoth(explain) FROM (EXPLAIN SELECT document.`a\\b` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'star', trimBoth(explain) FROM (EXPLAIN SELECT document.`a*` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'control character', trimBoth(explain) FROM (EXPLAIN SELECT document.`a\x01` FROM es) WHERE explain LIKE '%Source:%';
SELECT 'at sign and dash', trimBoth(explain) FROM (EXPLAIN SELECT document.`@timestamp`.`user-agent` FROM es) WHERE explain LIKE '%Source:%';

DROP TABLE es;
