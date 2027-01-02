-- a shard that gets a serialized query plan applies prewhere before final, as it does for the query text

SET serialize_query_plan = 1, prefer_localhost_replica = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, status String, flag UInt8, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY id;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 'new', 1, 1), (2, 'new', 1, 1), (3, 'new', 1, 1), (4, 'paid', 0, 1);
-- the new version of row 1 does not pass the conditions
INSERT INTO t VALUES (1, 'paid', 0, 2);

SELECT 'one column', count() FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE status = 'new';
SELECT 'two columns', count() FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE status = 'new' AND flag;
SELECT 'set from a subquery', count() FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE status IN (SELECT 'new');
SELECT 'prewhere and where', count() FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE flag WHERE status = 'new';
SELECT 'final from a setting', count() FROM cluster('test_shard_localhost', currentDatabase(), t) PREWHERE status = 'new' SETTINGS final = 1;
SELECT 'prewhere after final', count() FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE status = 'new'
SETTINGS apply_prewhere_after_final = 1;
SELECT id, status, version FROM cluster('test_shard_localhost', currentDatabase(), t) FINAL PREWHERE flag ORDER BY id;

DROP TABLE IF EXISTS t_dist;
CREATE TABLE t_dist AS t ENGINE = Distributed('test_shard_localhost', currentDatabase(), t);
SELECT 'distributed table', count() FROM t_dist FINAL PREWHERE status = 'new';

-- prewhere does not see the row that the policy hides
DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS src;
CREATE TABLE src AS t ENGINE = Null;
CREATE MATERIALIZED VIEW mv TO t AS SELECT * FROM src;
DROP ROW POLICY IF EXISTS policy ON mv;
CREATE ROW POLICY policy ON mv USING id != 3 TO CURRENT_USER;
SELECT 'row policy', count() FROM cluster('test_shard_localhost', currentDatabase(), mv) FINAL PREWHERE NOT throwIf(id = 3) AND flag;

-- these reads cannot apply prewhere before final
DROP TABLE IF EXISTS t_merge;
CREATE TABLE t_merge AS t ENGINE = Merge(currentDatabase(), '^t$');
SELECT count() FROM cluster('test_shard_localhost', currentDatabase(), t_merge) FINAL PREWHERE status = 'new'; -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM remote('127.0.0.2', merge({CLICKHOUSE_DATABASE:String}, '^t$')) FINAL PREWHERE status = 'new'; -- { serverError ILLEGAL_PREWHERE }

DROP ROW POLICY policy ON mv;
DROP TABLE t_merge, mv, src, t_dist, t;
