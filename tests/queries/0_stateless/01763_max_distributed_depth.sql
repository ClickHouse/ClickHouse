-- Tags: distributed, no-random-detach
-- Tag no-random-detach: the internal `ATTACH` of a reattached `Distributed` table resolves its empty remote database against `default`, so the cycle check misses the loop (issue #146900)

SET prefer_localhost_replica = 1;

DROP TABLE IF EXISTS tt6;

CREATE TABLE tt6
(
	`id` UInt32,
	`first_column` UInt32,
	`second_column` UInt32,
	`third_column` UInt32,
	`status` String

)
ENGINE = Distributed('test_shard_localhost', '', 'tt7', rand());

DROP TABLE IF EXISTS tt7;

-- Reattaching `tt6` must preserve its dependency on `tt7` in the current database.
SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1;

CREATE TABLE tt7 as tt6 ENGINE = Distributed('test_shard_localhost', '', 'tt6', rand()); -- {serverError INFINITE_LOOP}

DROP TABLE tt6;
