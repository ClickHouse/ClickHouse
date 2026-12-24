-- Tags: shard

-- A projection alias that reuses the name of a column expanded from `*` gives a result with two
-- columns of the same name. Each of them must keep its own values when a shard runs the query.

DROP TABLE IF EXISTS t_05320_fill;
DROP TABLE IF EXISTS t_05320_merge;
DROP TABLE IF EXISTS t_05320_dist;
DROP TABLE IF EXISTS t_05320;
CREATE TABLE t_05320 (d Date, v UInt64) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_05320 VALUES ('2026-01-01', 1), ('2026-01-02', 2);

SELECT *, d + 365 AS d FROM remote('127.0.0.2', currentDatabase(), t_05320) ORDER BY v FORMAT TSVWithNames;
SELECT *, number + 10 AS number FROM remote('127.0.0.2', numbers(2)) ORDER BY number FORMAT TSVWithNames;
SELECT *, toUInt64(5) AS number FROM remote('127.0.0.2', numbers(1));

-- Local shard.
SELECT *, d + 365 AS d FROM remote('127.0.0.1', currentDatabase(), t_05320) ORDER BY v SETTINGS prefer_localhost_replica = 1;
SELECT *, d + 365 AS d FROM remote('127.0.0.1', currentDatabase(), t_05320) ORDER BY v SETTINGS prefer_localhost_replica = 0;

SELECT *, d + 365 AS d FROM remote('127.0.0.2', currentDatabase(), t_05320) ORDER BY v SETTINGS serialize_query_plan = 1;

-- Two shards, each running the query to completion.
SELECT *, d + 365 AS d FROM remote('127.0.0.{2,3}', currentDatabase(), t_05320) WHERE v = 1 SETTINGS distributed_group_by_no_merge = 1;

SELECT *, number + 10 AS number FROM remote('127.0.0.2', numbers(2)) ORDER BY number SETTINGS extremes = 1;
SELECT *, sum(v) AS v FROM remote('127.0.0.2', currentDatabase(), t_05320) GROUP BY ALL WITH TOTALS ORDER BY d;

-- Same expression twice, and a named table expression.
SELECT v, v FROM remote('127.0.0.2', currentDatabase(), t_05320) ORDER BY 1;
SELECT *, d + 365 AS d FROM remote('127.0.0.2', currentDatabase(), t_05320) AS r ORDER BY v;

-- A Distributed table with one shard computes the whole query under merge().
CREATE TABLE t_05320_dist AS t_05320 ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_05320);
SELECT *, d + 365 AS d FROM merge(currentDatabase(), '^t_05320_dist$') ORDER BY v SETTINGS prefer_localhost_replica = 1 FORMAT TSVWithNames;
SELECT *, d + 365 AS d FROM merge(currentDatabase(), '^t_05320_dist$') ORDER BY v SETTINGS prefer_localhost_replica = 0;

CREATE TABLE t_05320_merge AS t_05320 ENGINE = Merge(currentDatabase(), '^t_05320_dist$');
SELECT *, d + 365 AS d FROM merge(currentDatabase(), '^t_05320_merge$') ORDER BY v;

-- An INTERPOLATE item finds its target column by name on the shard.
SELECT number, number FROM remote('127.0.0.1', numbers(2)) ORDER BY number * 2 WITH FILL FROM 0 TO 4 INTERPOLATE (number AS number + 1) SETTINGS prefer_localhost_replica = 0;
SELECT number, toUInt64(number) AS number FROM remote('127.0.0.2', numbers(2)) ORDER BY number * 2 WITH FILL FROM 0 TO 4 INTERPOLATE (number AS number + 1);
SELECT *, d + 365 AS d, toString(v) AS s FROM remote('127.0.0.2', currentDatabase(), t_05320) ORDER BY v WITH FILL FROM 0 TO 4 INTERPOLATE (s AS s || 'x');
CREATE TABLE t_05320_fill (k UInt64, number UInt64, number_1 UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_05320_fill VALUES (0, 0, 100), (2, 1, 200);
SELECT * EXCEPT number_1, number + 10 AS number FROM remote('127.0.0.2', currentDatabase(), t_05320_fill) ORDER BY k WITH FILL FROM 0 TO 4 INTERPOLATE (number_1 AS number_1 + 1);

DROP TABLE t_05320_fill;
DROP TABLE t_05320_merge;
DROP TABLE t_05320_dist;
DROP TABLE t_05320;
