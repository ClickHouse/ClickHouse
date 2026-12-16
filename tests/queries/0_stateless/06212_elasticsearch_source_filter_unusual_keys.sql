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

DROP TABLE es;
