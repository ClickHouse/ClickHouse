-- Tags: shard

-- `_shard_num` of a table read from shards is the shard number of the row, wherever the table stands in the `JOIN`.

CREATE TABLE l (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO l VALUES (1), (2);
CREATE TABLE d AS l ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), l);

-- { echoOn }

SELECT b._shard_num FROM system.one AS a INNER JOIN remote('127.0.0.{1,2}', system.one) AS b ON a.dummy = b.dummy ORDER BY 1;
SELECT count() FROM system.one AS a INNER JOIN remote('127.0.0.{1,2}', system.one) AS b ON a.dummy = b.dummy WHERE b._shard_num = 1;

SELECT d._shard_num AS s, count() FROM l INNER JOIN d ON l.id = d.id GROUP BY s ORDER BY s;
SELECT d._shard_num AS s, count() FROM l INNER JOIN d ON l.id = d.id GROUP BY s ORDER BY s SETTINGS prefer_localhost_replica = 0;
SELECT count() FROM l INNER JOIN d ON l.id = d.id WHERE d._shard_num = 1;
SELECT count() FROM l INNER JOIN d ON l.id = d.id AND d._shard_num = 2;
SELECT d.id, d._shard_num FROM l INNER JOIN d ON l.id = d.id PREWHERE d._shard_num = 2 ORDER BY ALL;
SELECT l.id, d._shard_num FROM l, d WHERE l.id = d.id ORDER BY ALL;

SELECT l.id, d._shard_num FROM l LEFT JOIN d ON l.id = d.id AND d.id = 1 AND d._shard_num = 1 ORDER BY ALL SETTINGS join_use_nulls = 0;
SELECT l.id, d._shard_num FROM l LEFT JOIN d ON l.id = d.id AND d.id = 1 AND d._shard_num = 1 ORDER BY ALL SETTINGS join_use_nulls = 1;

-- Both tables are read from shards.
SELECT a._shard_num, b._shard_num, count() FROM d AS a GLOBAL INNER JOIN d AS b ON a.id = b.id GROUP BY ALL ORDER BY ALL;
-- With a serialized plan a shard gives its own number to a table that it reads from other shards, also without a `JOIN` (see also https://github.com/ClickHouse/ClickHouse/issues/128574).
SELECT a._shard_num, b._shard_num, count() FROM d AS a INNER JOIN d AS b ON a.id = b.id GROUP BY ALL ORDER BY ALL SETTINGS distributed_product_mode = 'allow', serialize_query_plan = 0;
SELECT a._shard_num, b._shard_num, count() FROM d AS a INNER JOIN d AS b ON a.id = b.id GROUP BY ALL ORDER BY ALL SETTINGS distributed_product_mode = 'local';
SELECT _shard_num, count() FROM d WHERE id IN (SELECT b.id FROM l AS a INNER JOIN d AS b ON a.id = b.id PREWHERE b._shard_num = 1) GROUP BY ALL ORDER BY ALL SETTINGS distributed_product_mode = 'local';

-- The query is not sent for the left table.
SELECT d._shard_num, count() FROM d GLOBAL RIGHT JOIN l ON d.id = l.id GROUP BY ALL ORDER BY ALL;
SELECT d._shard_num, count() FROM d GLOBAL FULL JOIN l ON d.id = l.id GROUP BY ALL ORDER BY ALL;
SELECT a._shard_num, b._shard_num, count() FROM d AS a GLOBAL RIGHT JOIN d AS b ON a.id = b.id GROUP BY ALL ORDER BY ALL;
SELECT a._shard_num, b._shard_num, count() FROM d AS a GLOBAL RIGHT JOIN d AS b USING (_shard_num) GROUP BY ALL ORDER BY ALL;
SELECT d._shard_num, m._shard_num, count() FROM d GLOBAL RIGHT JOIN merge(currentDatabase(), '^d$') AS m ON d.id = m.id GROUP BY ALL ORDER BY ALL;

-- { echoOff }

DROP TABLE d;
DROP TABLE l;
