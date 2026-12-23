-- A wildcard or a column matcher in a stored expression would mean another expression after a column is added,
-- so `TTL` and the sharding key of `Distributed` do not expand them.

DROP TABLE IF EXISTS t_wildcards;
DROP TABLE IF EXISTS t_wildcards_dist;

CREATE TABLE t_wildcards (k Int32, c Int32, x UInt64, d DateTime) ENGINE = MergeTree ORDER BY k;

ALTER TABLE t_wildcards MODIFY TTL COLUMNS('d') + INTERVAL 1 DAY; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_wildcards MODIFY TTL d + INTERVAL 1 DAY WHERE COLUMNS('c') = 1; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_wildcards MODIFY TTL d + INTERVAL 1 DAY WHERE ignore(*); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_wildcards MODIFY TTL d + INTERVAL 1 DAY GROUP BY k SET x = count(*) + max(x); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_wildcards MODIFY TTL d + INTERVAL 1 DAY GROUP BY k SET x = max(x) + COLUMNS('k'); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_wildcards MODIFY COLUMN c Int32 TTL d + toIntervalDay(COLUMNS('k')); -- { serverError UNKNOWN_IDENTIFIER }

-- A subquery is a query of its own.
ALTER TABLE t_wildcards MODIFY TTL d + INTERVAL 1 DAY WHERE c IN (SELECT * FROM system.one);
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_wildcards' AND create_table_query LIKE '%WHERE c IN (SELECT * FROM system.one)%';

CREATE TABLE t_wildcards_dist AS t_wildcards ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_wildcards, *); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_wildcards_dist AS t_wildcards ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_wildcards, COLUMNS('k')); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_wildcards_dist AS t_wildcards ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_wildcards, cityHash64(*)); -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_wildcards_dist AS t_wildcards ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_wildcards, k + COLUMNS('k')); -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_wildcards;
