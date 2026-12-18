-- `SHUFFLE` over a single-shard `Distributed` table with `serialize_query_plan = 1`.
-- Expected behaviour: the `documentation["SHUFFLE"]` block in src/Parsers/ParserSelectQuery.cpp.
-- It says that `SHUFFLE` returns all rows in a uniformly random order, that `LIMIT n` turns it into a
-- uniformly random sample of n rows, and that the sorted random keys the initiator merges by are
-- attached only by remote servers that return a partial result. One shard is processed to the
-- `Complete` stage, so the shuffle of the plan that is sent to it carries no key column, and the shard
-- returns the final rows already shuffled. The same queries over a two-shard table are contrasted
-- below: there each shard returns a partial result and appends the key column, so the decoded step
-- carries a key. Every result here is order-independent, because the order is random.

SET allow_experimental_shuffle_query = 1;
SET serialize_query_plan = 1, prefer_localhost_replica = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;
SET max_threads = 3, max_block_size = 29;

DROP TABLE IF EXISTS shuffle_decode_local;
DROP TABLE IF EXISTS shuffle_decode_one;
DROP TABLE IF EXISTS shuffle_decode_two;
CREATE TABLE shuffle_decode_local (n UInt64) ENGINE = Memory;
INSERT INTO shuffle_decode_local SELECT number FROM numbers(300);
CREATE TABLE shuffle_decode_one AS shuffle_decode_local
ENGINE = Distributed(test_shard_localhost, currentDatabase(), shuffle_decode_local);
CREATE TABLE shuffle_decode_two AS shuffle_decode_local
ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shuffle_decode_local);

SELECT 'Shuffle steps and key columns of the plans sent to the shards';
-- One shard: one shuffle, no key column.
SELECT countIf(explain LIKE '%Shuffle (%'), countIf(explain LIKE '%Shuffle key:%')
FROM (EXPLAIN PLAN distributed = 1, actions = 1 SELECT n FROM shuffle_decode_one SHUFFLE);
-- Two shards: each of them shuffles and appends the key column the initiator merges by.
SELECT countIf(explain LIKE '%Shuffle (%'), countIf(explain LIKE '%Shuffle key:%')
FROM (EXPLAIN PLAN distributed = 1, actions = 1 SELECT n FROM shuffle_decode_two SHUFFLE);

SELECT 'All rows, in a random order';
SELECT count(), uniqExact(n), sum(n), arraySort(groupArray(n)) = range(300)
FROM (SELECT n FROM shuffle_decode_one SHUFFLE);

SELECT 'A sample of the rows';
SELECT count(), uniqExact(n), max(n) < 300 FROM (SELECT n FROM shuffle_decode_one SHUFFLE LIMIT 17);
SELECT count() FROM (SELECT n FROM shuffle_decode_one SHUFFLE LIMIT 400);
SELECT count() FROM (SELECT n FROM shuffle_decode_one SHUFFLE LIMIT 5 OFFSET 297);
SELECT count(), uniqExact(k) FROM (SELECT n % 11 AS k FROM shuffle_decode_one SHUFFLE LIMIT 4 BY k);

SELECT 'No rows';
SELECT count() FROM (SELECT n FROM shuffle_decode_one WHERE n >= 300 SHUFFLE);
SELECT count() FROM (SELECT n FROM shuffle_decode_one SHUFFLE LIMIT 0);

SELECT 'Two shards: the decoded shuffle carries the appended key column';
SELECT count(), uniqExact(n), sum(n) FROM (SELECT n FROM shuffle_decode_two SHUFFLE);
SELECT count(), max(n) < 300 FROM (SELECT n FROM shuffle_decode_two SHUFFLE LIMIT 23);
SELECT count() FROM (SELECT n FROM shuffle_decode_two WHERE n >= 300 SHUFFLE);

DROP TABLE shuffle_decode_two;
DROP TABLE shuffle_decode_one;
DROP TABLE shuffle_decode_local;
