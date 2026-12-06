-- Tags: no-fasttest, no-replicated-database, need-query-parameters
-- Tag no-fasttest: the `S3Queue` table engine is not built in the fast test.
-- Tag no-replicated-database: every replica creates the queue on the same Keeper path
-- Tag need-query-parameters: uses the `s3_conn` parameter (the test S3 endpoint)

-- A loopback hash self-join of an ordered `commit_on_select = 1` queue: both scans are one
-- server-side query (the view body) reading the same queue twice. The scans share one pipeline
-- that may gate one of them on the other's completion (a hash join pulls the build side to
-- completion first), so no schedule of the two scans is deadlock-free and the query must fail
-- with a clear error at pipeline construction instead of waiting for the sibling scan's lock.
-- A second query reading the queue once works normally: split the read into separate queries.
-- The user timeout below must comfortably exceed the deadlock detector's 2 s grace period: an
-- equal timeout races the detector on slow CI builds and the raw 159 can fire before the 620.

CREATE TABLE q (x UInt64)
ENGINE = S3Queue(s3_conn, filename = {CLICKHOUSE_DATABASE:String} || '/05906_q/*', format = CSV)
SETTINGS mode = 'ordered', buckets = 1, keeper_path = '/clickhouse/{database}/05906_q',
         processing_threads_num = 1, commit_on_select = 1;

CREATE VIEW v AS SELECT a.x FROM q AS a ALL INNER JOIN q AS b ON a.x = b.x;

SELECT count() FROM remote('127.0.0.1:9000', currentDatabase(), 'v')
SETTINGS stream_like_engine_allow_direct_select = 1, prefer_localhost_replica = 0,
         join_algorithm = 'hash', query_plan_join_swap_table = 'false', max_execution_time = 10; -- { serverError QUERY_NOT_ALLOWED }

-- Splitting the read into separate queries is the escape hatch: one scan reads the queue once.
SELECT count() FROM q;

DROP VIEW v;
DROP TABLE q SYNC;