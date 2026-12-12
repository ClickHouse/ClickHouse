-- The expressions of a query are matched with the expressions of a key by one function, `matchTrees`,
-- not only for projections. `CAST(t AS DATE)`, `CAST(t AS Date)` and `t::Date` are one function of `t`,
-- so a table sorted by one of them is read in order for the others.

-- The plan of the initiator of parallel replicas may have no `ReadFromMergeTree`.
SET enable_parallel_replicas = 0;
-- A reversed key is read in reverse order.
SET force_primary_key_reverse_order = 0;
SET optimize_read_in_order = 1, optimize_aggregation_in_order = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (t DateTime64(3, 'UTC'), x UInt64) ENGINE = MergeTree ORDER BY CAST(t AS DATE);
INSERT INTO tab SELECT toDateTime64('2024-01-01 00:00:00', 3, 'UTC') + number * 3600, number FROM numbers(3000);

SELECT 'ORDER BY CAST(t AS DATE)', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY CAST(t AS DATE) LIMIT 5);
SELECT 'ORDER BY CAST(t AS Date)', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY CAST(t AS Date) LIMIT 5);
SELECT 'ORDER BY t::Date', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY t::Date LIMIT 5);
SELECT 'ORDER BY CAST(t, \'Date\')', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY CAST(t, 'Date') LIMIT 5);
SELECT 'GROUP BY t::Date', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT t::Date AS d, count() FROM tab GROUP BY d);

-- Another type is another function.
SELECT 'ORDER BY t::Date32', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY t::Date32 LIMIT 5);
SELECT 'ORDER BY CAST(t AS DateTime(\'UTC\'))', countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT x FROM tab ORDER BY CAST(t AS DateTime('UTC')) LIMIT 5);

SELECT 'The first rows', groupArray(x) FROM (SELECT x FROM tab ORDER BY t::Date, x LIMIT 5);
SELECT 'The last rows', groupArray(x) FROM (SELECT x FROM tab ORDER BY t::Date DESC, x DESC LIMIT 5);
SELECT 'Days', count(), min(d), max(d), sum(c) FROM (SELECT t::Date AS d, count() AS c FROM tab GROUP BY d);

DROP TABLE tab;
