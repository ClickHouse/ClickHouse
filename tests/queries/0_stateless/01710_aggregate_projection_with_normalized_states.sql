DROP TABLE IF EXISTS r;

select finalizeAggregation(cast(quantileState(0)(arrayJoin([1,2,3])) as AggregateFunction(quantile(1), UInt8)));

CREATE TABLE r (
     x String,
     a LowCardinality(String),
     q AggregateFunction(quantilesTiming(0.5, 0.95, 0.99), Int64),
     s Int64,
     PROJECTION p
         (SELECT a, quantilesTimingMerge(0.5, 0.95, 0.99)(q), sum(s) GROUP BY a)
) Engine=SummingMergeTree order by (x, a)
SETTINGS deduplicate_merge_projection_mode = 'drop';  -- should set it to rebuild once projection is supported with SummingMergeTree

insert into r
select number%100 x,
       'x' a,
       quantilesTimingState(0.5, 0.95, 0.99)(number::Int64) q,
       sum(1) s
from numbers(1000)
group by x,a;

SELECT
       ifNotFinite(quantilesTimingMerge(0.95)(q)[1],0) as d1,
       ifNotFinite(quantilesTimingMerge(0.99)(q)[1],0) as d2,
       ifNotFinite(quantilesTimingMerge(0.50)(q)[1],0) as d3,
       sum(s)
FROM cluster('test_cluster_two_shards', currentDatabase(), r)
WHERE a = 'x'
settings prefer_localhost_replica=0;

SELECT quantilesTimingMerge(0.95)(q), quantilesTimingMerge(toInt64(1))(q) FROM remote('127.0.0.{1,2}', currentDatabase(), r);

DROP TABLE r;

DROP TABLE IF EXISTS q;
DROP TABLE IF EXISTS qs;
DROP TABLE IF EXISTS qp;

-- the singular and plural spellings of a quantile function share a state, so either can use the other's projection
CREATE TABLE q (k UInt8, x Float64, PROJECTION p (SELECT k, quantile(0.5)(x), quantile(0.75)(x) GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO q SELECT number % 2, number FROM numbers(20);
CREATE TABLE qs (k UInt8, x Float64, PROJECTION p (SELECT k, quantiles(0.5, 0.75)(x), quantilesTiming(0.5)(x) GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO qs SELECT number % 2, number FROM numbers(20);

SELECT k, quantile(0.5)(x), quantile(0.75)(x) FROM q GROUP BY k ORDER BY k SETTINGS optimize_syntax_fuse_functions = 1, optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantile(0.1)(x), quantile(0.9)(x) FROM q GROUP BY k WITH TOTALS ORDER BY k SETTINGS optimize_syntax_fuse_functions = 1, optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantile(0.1)(x), quantile(0.9)(x) FROM q GROUP BY k WITH ROLLUP ORDER BY k SETTINGS optimize_syntax_fuse_functions = 1, optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantiles(0.25, 0.9)(x) FROM q GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantile(0.5)(x), quantile(0.9)(x) FROM qs GROUP BY k WITH TOTALS ORDER BY k SETTINGS optimize_syntax_fuse_functions = 0, optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantileTiming(0.9)(x) FROM qs GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p';
SELECT k, quantile(0.5)(x), quantile(0.75)(x) FROM remote('127.0.0.{1,2}', currentDatabase(), q) GROUP BY k ORDER BY k SETTINGS optimize_syntax_fuse_functions = 1, optimize_use_projections = 1;

-- a part written before the projection was added is aggregated together with the projection's states
CREATE TABLE qp (k UInt8, x Float64) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES qp;
INSERT INTO qp SELECT number % 2, number FROM numbers(20);
ALTER TABLE qp ADD PROJECTION p (SELECT k, quantile(0.5)(x), quantile(0.75)(x) GROUP BY k);
INSERT INTO qp SELECT number % 2, number + 20 FROM numbers(20);
SELECT k, quantile(0.5)(x), quantile(0.75)(x) FROM qp GROUP BY k ORDER BY k SETTINGS optimize_syntax_fuse_functions = 1, optimize_use_projections = 1, force_optimize_projection_name = 'p';

DROP TABLE q;
DROP TABLE qs;
DROP TABLE qp;
