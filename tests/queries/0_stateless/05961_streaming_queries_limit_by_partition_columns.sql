-- Tags: no-parallel-replicas, no-random-settings
-- LIMIT BY the partition column drops its keys per stream only when every stream holds one partition,
-- which a STREAM read does not guarantee.

SET enable_streaming_queries = 1;
SET explain_query_plan_default = 'legacy';

DROP TABLE IF EXISTS t_streaming_limit_by;
CREATE TABLE t_streaming_limit_by (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY tuple() PARTITION BY a;
SYSTEM STOP MERGES t_streaming_limit_by;
INSERT INTO t_streaming_limit_by SELECT number % 3, number FROM numbers(1000);
INSERT INTO t_streaming_limit_by SELECT number % 3, number FROM numbers(1000);

SELECT count() FROM (EXPLAIN actions = 1 SELECT a FROM t_streaming_limit_by LIMIT 2 BY a SETTINGS allow_limit_by_partitions_independently = 1, max_threads = 2) WHERE explain LIKE '%One group per stream: 1%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT a FROM t_streaming_limit_by STREAM LIMIT 2 BY a SETTINGS allow_limit_by_partitions_independently = 1, max_threads = 2) WHERE explain LIKE '%One group per stream: 1%';

DROP TABLE t_streaming_limit_by;
