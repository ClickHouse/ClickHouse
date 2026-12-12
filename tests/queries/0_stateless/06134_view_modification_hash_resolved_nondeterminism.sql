-- Tags: no-ordinary-database
-- no-ordinary-database: a view has no modification hash without a table UUID.

-- A view whose stored query uses a function that is non-deterministic only after it is resolved
-- (the overload resolver of `arrayReduce` is deterministic, the function it builds for an unseeded
-- `groupArraySample` is not; an unseeded aggregate function is not a regular function at all) must not
-- report a modification hash: its rows can change while every table it reads stays the same.
-- The seeded forms are deterministic and keep the hash.

DROP VIEW IF EXISTS v_array_reduce;
DROP VIEW IF EXISTS v_aggregate;
DROP VIEW IF EXISTS v_array_reduce_seeded;
DROP VIEW IF EXISTS v_aggregate_seeded;
DROP TABLE IF EXISTS t;

CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t SELECT number FROM numbers(100);

CREATE VIEW v_array_reduce AS SELECT arrayReduce('groupArraySample(1)', range(10)) AS s;
CREATE VIEW v_aggregate AS SELECT groupArraySample(1)(x) AS s FROM t;
CREATE VIEW v_array_reduce_seeded AS SELECT arrayReduce('groupArraySample(1, 42)', range(10)) AS s;
CREATE VIEW v_aggregate_seeded AS SELECT groupArraySample(1, 42)(x) AS s FROM t;

SELECT name, modification_hash IS NULL
FROM system.tables
WHERE database = currentDatabase() AND name LIKE 'v\\_%'
ORDER BY name;

DROP VIEW v_array_reduce;
DROP VIEW v_aggregate;
DROP VIEW v_array_reduce_seeded;
DROP VIEW v_aggregate_seeded;
DROP TABLE t;
