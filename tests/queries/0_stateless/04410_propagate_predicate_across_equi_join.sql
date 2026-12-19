-- Tags: long
SET query_plan_remove_unused_joins = 0; -- The joins are what is tested, including the ones whose other side is not read
SET enable_join_runtime_filters = 0;
-- Under parallel replicas the reads are remote and the pass bails
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS prop_orders;
DROP TABLE IF EXISTS prop_lineitem;
DROP TABLE IF EXISTS prop_mem;
DROP TABLE IF EXISTS prop_two_key;

CREATE TABLE prop_orders   (orderkey UInt64, custkey UInt64, payload String) ENGINE = MergeTree ORDER BY orderkey;
CREATE TABLE prop_lineitem (orderkey UInt64, custkey UInt64, payload String) ENGINE = MergeTree ORDER BY orderkey;
CREATE TABLE prop_mem      (orderkey UInt64) ENGINE = Memory;
CREATE TABLE prop_two_key  (orderkey UInt64, custkey UInt64) ENGINE = MergeTree ORDER BY (orderkey, custkey);

INSERT INTO prop_orders   SELECT number, number % 1000, toString(number) FROM numbers(1000000);
INSERT INTO prop_lineitem SELECT number, number % 1000, toString(number) FROM numbers(1000000);
-- Keys only on the left, for the unmatched-rows case below
INSERT INTO prop_orders   SELECT number, number % 1000, toString(number) FROM numbers(1000000, 10);
INSERT INTO prop_mem      SELECT number FROM numbers(1000);
INSERT INTO prop_two_key  SELECT number, number % 100 FROM numbers(10000);

-- 1 occurrence = source side only, 2 = copied to the target too

-- INNER JOIN, equality on the left subquery
SELECT 'inner eq',
       countIf(explain LIKE '%ilter column:%orderkey = 12345%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 12345) AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

-- LEFT JOIN, range predicate
SELECT 'left between',
       countIf(explain LIKE '%orderkey >= 100000%' OR explain LIKE '%orderkey <= 100100%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT sum(l.orderkey)
    FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 100000 AND 100100) AS o
    LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

-- Predicate on a non-key column, nothing to copy
SELECT 'non-key',
       countIf(explain LIKE '%ilter column:%orderkey =%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE payload = 'x') AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

-- FULL JOIN is unsound to copy across
SELECT 'full join',
       countIf(explain LIKE '%ilter column:%orderkey = 1%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 1) AS o
    FULL JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

-- Setting off (source-side filter only)
SELECT 'setting off',
       countIf(explain LIKE '%ilter column:%orderkey = 1%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 1) AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
    SETTINGS query_plan_propagate_predicate_across_join = 0
);

-- Multi-clause JOIN, the filter still travels via its own key
SELECT 'multi-clause',
       countIf(explain LIKE '%ilter column:%orderkey = 42%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey AND o.custkey = l.custkey
);

-- Target is not indexed (Memory), bail
SELECT 'non-indexed target',
       countIf(explain LIKE '%ilter column:%orderkey = 1%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 1) AS o
    INNER JOIN prop_mem AS l ON o.orderkey = l.orderkey
);

-- LEFT JOIN, R->L would drop unmatched left rows
SELECT 'left, filter on rhs',
       countIf(explain LIKE '%ilter column:%orderkey = 1%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_orders AS o
    LEFT JOIN (SELECT * FROM prop_lineitem WHERE orderkey = 1) AS l ON o.orderkey = l.orderkey
);

-- Non-deterministic predicate: the target would be filtered by a different value
SELECT 'non-deterministic',
       countIf(explain LIKE '%ilter column:%orderkey =%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = rand() % 100) AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

-- Same answer either way
SELECT 'result match',
       (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 100 AND 200) AS o
        INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey)
     - (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 100 AND 200) AS o
        INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- LEFT JOIN where 10 of the 15 left rows have no match. Compare the joined values, not the count:
-- dropping matching target rows would leave the count intact and only lower the sum
WITH
    (SELECT (count(), countIf(l.orderkey = 0), sum(l.orderkey))
     FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 999995 AND 1000009) AS o
     LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey) AS with_pass,
    (SELECT (count(), countIf(l.orderkey = 0), sum(l.orderkey))
     FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 999995 AND 1000009) AS o
     LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
     SETTINGS query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'left unmatched keys', with_pass, with_pass = without_pass;

-- Computed equi-key: the copy would reference a column missing from the target header
SELECT 'computed key',
       countIf(explain LIKE '%ilter column:%orderkey = 42%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
    INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey + 1
);

SELECT 'computed key correctness',
       (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
        INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey + 1)
     - (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
        INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey + 1
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- The target subquery computes `orderkey`, so the copy could not prune anything
SELECT 'computed target key',
       countIf(explain LIKE '%ilter column:%orderkey = 42%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
    INNER JOIN (SELECT orderkey + 1000000 AS orderkey FROM prop_lineitem) AS l ON o.orderkey = l.orderkey
);

SELECT 'computed target key correctness',
       (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
        INNER JOIN (SELECT orderkey + 1000000 AS orderkey FROM prop_lineitem) AS l ON o.orderkey = l.orderkey)
     - (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 42) AS o
        INNER JOIN (SELECT orderkey + 1000000 AS orderkey FROM prop_lineitem) AS l ON o.orderkey = l.orderkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- Target with its own pushed-down filter. Count granules, so the copy is credited only when it prunes
WITH
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
         INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
         WHERE l.custkey != 999999
     )) AS with_pass,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
         INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
         WHERE l.custkey != 999999
         SETTINGS query_plan_propagate_predicate_across_join = 0
     )) AS without_pass
SELECT 'filtered target prunes', with_pass < without_pass;

-- Same shape, but the target subquery computes the key under the primary key's name
SELECT 'filtered computed target key',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    INNER JOIN (SELECT orderkey + 1000000 AS orderkey, payload FROM prop_lineitem WHERE payload != '') AS l
        ON o.orderkey = l.orderkey
);

-- Filter on the right input: the copy runs in the other direction
SELECT 'inner eq rhs',
       countIf(explain LIKE '%ilter column:%orderkey = 777%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_orders AS o
    INNER JOIN (SELECT * FROM prop_lineitem WHERE orderkey = 777) AS l ON o.orderkey = l.orderkey
);

-- Both inputs filtered: each direction sees the other side as it was before the first copy
SELECT 'both sides propagate',
       countIf(explain LIKE '%ilter column:%orderkey = 555%'),
       countIf(explain LIKE '%ilter column:%custkey = 7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_two_key WHERE orderkey = 555) AS a
    INNER JOIN (SELECT * FROM prop_two_key WHERE custkey = 7) AS b
        ON a.orderkey = b.orderkey AND a.custkey = b.custkey
);

SELECT 'both sides propagate correctness',
       (SELECT count() FROM (SELECT * FROM prop_two_key WHERE orderkey = 555) AS a
        INNER JOIN (SELECT * FROM prop_two_key WHERE custkey = 7) AS b
            ON a.orderkey = b.orderkey AND a.custkey = b.custkey)
     - (SELECT count() FROM (SELECT * FROM prop_two_key WHERE orderkey = 555) AS a
        INNER JOIN (SELECT * FROM prop_two_key WHERE custkey = 7) AS b
            ON a.orderkey = b.orderkey AND a.custkey = b.custkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- `ANY` keeps at most one match per key, and a key predicate takes whole key groups
SELECT 'any inner',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    ANY INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

SELECT 'any inner correctness',
       (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
        ANY INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey)
     - (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
        ANY INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- `ANY LEFT` keeps every left row, so the copy must not remove a match or an unmatched row
SELECT 'any left',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    ANY LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

WITH
    (SELECT (count(), countIf(l.orderkey = 0), sum(l.orderkey))
     FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 999995 AND 1000009) AS o
     ANY LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey) AS with_pass,
    (SELECT (count(), countIf(l.orderkey = 0), sum(l.orderkey))
     FROM (SELECT * FROM prop_orders WHERE orderkey BETWEEN 999995 AND 1000009) AS o
     ANY LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
     SETTINGS query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'any left unmatched keys', with_pass, with_pass = without_pass;

-- `SEMI` only asks whether a match exists, and a key predicate keeps whole key groups
SELECT 'semi left',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    SEMI LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
);

SELECT 'semi left correctness',
       (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
        SEMI LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey)
     - (SELECT count() FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
        SEMI LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

-- `any_join_distinct_right_table_keys` turns these into `SEMI LEFT` and `RightAny`
SELECT 'legacy any inner',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    ANY INNER JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
    SETTINGS any_join_distinct_right_table_keys = 1
);

SELECT 'legacy any left',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    ANY LEFT JOIN prop_lineitem AS l ON o.orderkey = l.orderkey
    SETTINGS any_join_distinct_right_table_keys = 1
);

-- Index analysis cannot reach past `DISTINCT`, so the predicate stays on the source side
SELECT 'distinct target',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    INNER JOIN (SELECT DISTINCT orderkey FROM prop_lineitem) AS l ON o.orderkey = l.orderkey
);

-- A subquery `ORDER BY` is removed before the pass runs, so this one does propagate
SELECT 'sorted target',
       countIf(explain LIKE '%ilter column:%orderkey = 4242%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_orders WHERE orderkey = 4242) AS o
    INNER JOIN (SELECT * FROM prop_lineitem ORDER BY custkey) AS l ON o.orderkey = l.orderkey
);

-- `KeyCondition` cannot use `key = key`, so it must stay on the source side
SELECT 'key vs key',
       countIf(explain LIKE '%ilter column:%orderkey = %custkey%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_two_key WHERE orderkey = custkey) AS a
    INNER JOIN prop_two_key AS b ON a.orderkey = b.orderkey AND a.custkey = b.custkey
);

SELECT 'key vs key correctness',
       (SELECT count() FROM (SELECT * FROM prop_two_key WHERE orderkey = custkey) AS a
        INNER JOIN prop_two_key AS b ON a.orderkey = b.orderkey AND a.custkey = b.custkey)
     - (SELECT count() FROM (SELECT * FROM prop_two_key WHERE orderkey = custkey) AS a
        INNER JOIN prop_two_key AS b ON a.orderkey = b.orderkey AND a.custkey = b.custkey
        SETTINGS query_plan_propagate_predicate_across_join = 0);

DROP TABLE prop_orders;
DROP TABLE prop_lineitem;
DROP TABLE prop_mem;
DROP TABLE prop_two_key;

-- ASOF: a left row's candidates are the right rows with equal keys, and a key predicate takes whole key groups
DROP TABLE IF EXISTS prop_asof_trades;
DROP TABLE IF EXISTS prop_asof_quotes;
DROP TABLE IF EXISTS prop_asof_fl;
DROP TABLE IF EXISTS prop_asof_fr;

CREATE TABLE prop_asof_trades (sym LowCardinality(String), ts UInt64, qty UInt64) ENGINE = MergeTree ORDER BY (sym, ts);
CREATE TABLE prop_asof_quotes (sym LowCardinality(String), ts UInt64, bid UInt64) ENGINE = MergeTree ORDER BY (sym, ts);
INSERT INTO prop_asof_trades SELECT 's' || toString(number % 100), number * 7 % 1000000, number FROM numbers(10000);
-- No quote at or before ts 0 for these, so `>=` leaves them unmatched
INSERT INTO prop_asof_trades SELECT 's' || toString(number), 0, 0 FROM numbers(1, 99);
INSERT INTO prop_asof_quotes SELECT 's' || toString(number % 100), number, cityHash64(number) % 1000 FROM numbers(1000000);

SELECT 'asof inner',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_asof_trades WHERE sym = 's7') AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
);

-- The filter above the join is pushed to the left input first
SELECT 'asof inner where',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE t.sym = 's7'
);

SELECT 'asof left where',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE t.sym = 's7'
);

SELECT 'asof in set',
       countIf(explain LIKE '%ilter column:%sym IN %s3%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE t.sym IN ('s3', 's7')
    SETTINGS join_algorithm = 'full_sorting_merge'
);

SELECT 'asof inner rhs',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN (SELECT * FROM prop_asof_quotes WHERE sym = 's7') AS q ON t.sym = q.sym AND t.ts >= q.ts
);

-- LEFT ASOF keeps unmatched left rows, so R->L must not copy
SELECT 'asof left, filter on rhs',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    LEFT ASOF JOIN (SELECT * FROM prop_asof_quotes WHERE sym = 's7') AS q ON t.sym = q.sym AND t.ts >= q.ts
);

-- The ASOF column is not an equality key, so a predicate on it decides which row is closest
SELECT 'asof ts not copied',
       countIf(explain LIKE '%ilter column:%ts > 500000%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_asof_trades WHERE ts > 500000) AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
);

WITH
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE t.sym = 's7'
         SETTINGS join_algorithm = 'full_sorting_merge'
     )) AS with_pass,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE t.sym = 's7'
         SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0
     )) AS without_pass
SELECT 'asof prunes', with_pass < without_pass;

-- Compare the joined values: removing the closest quote would change `sum(q.bid)`, not the count
WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof correctness inner hash >=', with_pass, with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts < q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts < q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof correctness inner full_sorting_merge <', with_pass, with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts > q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts > q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof correctness left hash >', with_pass, with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts <= q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts <= q.ts
     WHERE t.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof correctness left full_sorting_merge <=', with_pass, with_pass = without_pass;

-- An input whose rows a stateful function numbers gets no copy: pruning its read would renumber them
DROP TABLE IF EXISTS prop_asof_stl;
DROP TABLE IF EXISTS prop_asof_str;
CREATE TABLE prop_asof_stl (k UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (k, ts) SETTINGS index_granularity = 1;
CREATE TABLE prop_asof_str (k UInt64, z UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO prop_asof_stl VALUES (7, 100);
INSERT INTO prop_asof_str SELECT number, 99 FROM numbers(10);

WITH
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_str) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_str) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful input hash', with_pass = without_pass;

WITH
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_str) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_str) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful input full_sorting_merge', with_pass = without_pass;

-- The same for an INNER JOIN, and when the join computes the numbering itself
WITH
    (SELECT sum(q.n)
     FROM (SELECT * FROM prop_asof_stl WHERE k = 7) AS t ALL INNER JOIN (SELECT k, rowNumberInAllBlocks() AS n FROM prop_asof_str) AS q ON t.k = q.k
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.n)
     FROM (SELECT * FROM prop_asof_stl WHERE k = 7) AS t ALL INNER JOIN (SELECT k, rowNumberInAllBlocks() AS n FROM prop_asof_str) AS q ON t.k = q.k
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'inner stateful input', with_pass = without_pass;

WITH
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.z + rowNumberInAllBlocks()
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.z + rowNumberInAllBlocks()
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful join condition', with_pass = without_pass;

-- `sleepEachRow` throws `TOO_SLOW` by the number of rows it sees, so it must see all of them:
-- 1 = only the left input is filtered, 2 = the copy reached the right one
SELECT 'asof side effect input',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN (SELECT k, toUInt64(sleepEachRow(0.3)) AS ts FROM prop_asof_str) AS q
              ON t.k = q.k AND t.ts >= q.ts WHERE t.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN (SELECT k, z AS ts FROM prop_asof_str) AS q
              ON t.k = q.k AND t.ts >= q.ts WHERE t.k = 7 SETTINGS join_algorithm = 'hash'));

SELECT 'asof side effect read filters and join',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN (SELECT * FROM prop_asof_str WHERE sleepEachRow(0.3) = 0) AS q
              ON t.k = q.k AND t.ts >= q.z WHERE t.k = 7 SETTINGS join_algorithm = 'full_sorting_merge')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN (SELECT * FROM prop_asof_str PREWHERE sleepEachRow(0.3) = 0) AS q
              ON t.k = q.k AND t.ts >= q.z WHERE t.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q
              ON t.k = q.k AND t.ts >= q.z + sleepEachRow(0.3) WHERE t.k = 7 SETTINGS join_algorithm = 'hash'));

DROP ROW POLICY IF EXISTS prop_asof_side_effect_policy ON prop_asof_str;
CREATE ROW POLICY prop_asof_side_effect_policy ON prop_asof_str USING sleepEachRow(0.3) = 0 TO ALL;
SELECT 'asof side effect row policy',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q
              ON t.k = q.k AND t.ts >= q.z WHERE t.k = 7 SETTINGS join_algorithm = 'full_sorting_merge'));
DROP ROW POLICY prop_asof_side_effect_policy ON prop_asof_str;

-- And when the reader numbers the rows to fill a column the part does not have
ALTER TABLE prop_asof_str ADD COLUMN ts UInt64 DEFAULT rowNumberInAllBlocks();
WITH
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful default', with_pass = without_pass;

-- And for a filter the read evaluates itself
WITH
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, z FROM prop_asof_str PREWHERE rowNumberInAllBlocks() >= 2) AS q ON t.k = q.k AND t.ts >= q.z
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN (SELECT k, z FROM prop_asof_str PREWHERE rowNumberInAllBlocks() >= 2) AS q ON t.k = q.k AND t.ts >= q.z
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful prewhere', with_pass = without_pass;

DROP ROW POLICY IF EXISTS prop_asof_policy ON prop_asof_str;
CREATE ROW POLICY prop_asof_policy ON prop_asof_str USING rowNumberInAllBlocks() >= 2 TO ALL;
WITH
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.z
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_stl AS t ASOF JOIN prop_asof_str AS q ON t.k = q.k AND t.ts >= q.z
     WHERE t.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful row policy', with_pass = without_pass;
DROP ROW POLICY prop_asof_policy ON prop_asof_str;

DROP TABLE prop_asof_stl;
DROP TABLE prop_asof_str;

-- Float keys are not copied across ASOF: `IN` tells NaN payloads apart, a merge join does not
CREATE TABLE prop_asof_fl (k Float64, ts UInt64, v String) ENGINE = MergeTree ORDER BY (k, ts);
CREATE TABLE prop_asof_fr (k Float64, ts UInt64, v String) ENGINE = MergeTree ORDER BY (k, ts);
INSERT INTO prop_asof_fl VALUES (0., 10, 'l_pos'), (-0., 10, 'l_neg'), (nan, 10, 'l_nan');
INSERT INTO prop_asof_fr VALUES (-0., 9, 'r_neg9'), (0., 8, 'r_pos8'), (0., 5, 'r_pos5');
-- A NaN with another payload than the `nan` literal
INSERT INTO prop_asof_fr SELECT reinterpret(toUInt64(9221120237041090561), 'Float64'), 7, 'r_nan_payload';

SELECT 'asof float key',
       countIf(explain LIKE '%ilter column:%k = 0%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_asof_fl WHERE k = 0) AS t
    ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
    SETTINGS join_algorithm = 'hash'
);

SELECT 'asof float key rows', t.v, q.v
FROM (SELECT * FROM prop_asof_fl WHERE k = 0) AS t
ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
ORDER BY ALL
SETTINGS join_algorithm = 'hash';

SELECT 'asof float key in',
       countIf(explain LIKE '%ilter column:%k IN (nan%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM (SELECT * FROM prop_asof_fl WHERE k IN (nan, 1.)) AS t
    ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
    SETTINGS join_algorithm = 'full_sorting_merge'
);

SELECT 'asof float key in rows', t.v, q.v
FROM (SELECT * FROM prop_asof_fl WHERE k IN (nan, 1.)) AS t
ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge';

WITH
    (SELECT groupArraySorted(10)((t.v, q.v))
     FROM (SELECT * FROM prop_asof_fl WHERE k IN (nan, 1.)) AS t
     ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
     SETTINGS join_algorithm = 'full_sorting_merge') AS with_pass,
    (SELECT groupArraySorted(10)((t.v, q.v))
     FROM (SELECT * FROM prop_asof_fl WHERE k IN (nan, 1.)) AS t
     ASOF JOIN prop_asof_fr AS q ON t.k = q.k AND t.ts >= q.ts
     SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof float key in correctness', with_pass = without_pass;

-- A condition on the right key stays above an ASOF join, and is copied from there to both sides for INNER
WITH
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym = 's7'
         SETTINGS join_algorithm = 'hash'
     )) AS rhs_on,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym = 's7'
         SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0
     )) AS rhs_off,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE t.sym = 's7'
         SETTINGS join_algorithm = 'hash'
     )) AS lhs_on
SELECT 'asof rhs where prunes like lhs', rhs_on = lhs_on, rhs_on < rhs_off;

-- 1 = the filter above the join only, 3 = copied to both sides as well
SELECT 'asof rhs where copied',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE q.sym = 's7'
    SETTINGS join_algorithm = 'hash'
);

WITH
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym IN ('s3', 's7')
         SETTINGS join_algorithm = 'full_sorting_merge'
     )) AS rhs_on,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym IN ('s3', 's7')
         SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0
     )) AS rhs_off,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE t.sym IN ('s3', 's7')
         SETTINGS join_algorithm = 'full_sorting_merge'
     )) AS lhs_on
SELECT 'asof rhs where in set prunes like lhs', rhs_on = lhs_on, rhs_on < rhs_off;

SELECT 'asof rhs where in set copied',
       countIf(explain LIKE '%ilter column:%sym IN %s3%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE q.sym IN ('s3', 's7')
    SETTINGS join_algorithm = 'full_sorting_merge'
);

-- LEFT ASOF returns unmatched left rows with default right keys, so the condition must stay where it is
WITH
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym = 's7'
         SETTINGS join_algorithm = 'hash'
     )) AS with_pass,
    (SELECT sum(toUInt64OrZero(extract(explain, 'Granules: ([0-9]+)/')))
     FROM (
         EXPLAIN PLAN indexes=1
         SELECT count()
         FROM prop_asof_trades AS t
         LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
         WHERE q.sym = 's7'
         SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0
     )) AS without_pass
SELECT 'asof left rhs where not copied', with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE q.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE q.sym IN ('s3', 's7') SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs correctness inner hash >=', with_pass, with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts < q.ts
     WHERE q.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts < q.ts
     WHERE q.sym IN ('s3', 's7') SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs correctness inner full_sorting_merge <', with_pass, with_pass = without_pass;

WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts > q.ts
     WHERE q.sym != 's3' SETTINGS join_algorithm = 'hash') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts > q.ts
     WHERE q.sym != 's3' SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs correctness inner hash > not equals', with_pass, with_pass = without_pass;

-- The unmatched `s3` rows have `q.sym = ''` here, so they pass `q.sym != 's3'`
WITH
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE q.sym != 's3' SETTINGS join_algorithm = 'hash') AS with_pass,
    (SELECT (count(), countIf(q.bid = 0 AND q.ts = 0), sum(q.bid), sum(cityHash64(t.qty, q.ts)))
     FROM prop_asof_trades AS t LEFT ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE q.sym != 's3' SETTINGS join_algorithm = 'hash', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs correctness left hash >= not equals', with_pass, with_pass = without_pass;

-- The closest quote of the left NaN is the NaN with another payload, which `IN` rejects
DROP TABLE IF EXISTS prop_asof_nl;
DROP TABLE IF EXISTS prop_asof_nr;
CREATE TABLE prop_asof_nl (k Float64, ts UInt64, v String) ENGINE = MergeTree ORDER BY (k, ts);
CREATE TABLE prop_asof_nr (k Float64, ts UInt64, v String) ENGINE = MergeTree ORDER BY (k, ts);
INSERT INTO prop_asof_nl VALUES (nan, 10, 'l_nan');
INSERT INTO prop_asof_nr VALUES (nan, 5, 'r_nan5');
INSERT INTO prop_asof_nr SELECT reinterpret(toUInt64(9221120237041090561), 'Float64'), 7, 'r_nan7_payload';

SELECT 'asof rhs float key rows', t.v, q.v
FROM prop_asof_nl AS t ASOF JOIN prop_asof_nr AS q ON t.k = q.k AND t.ts >= q.ts
WHERE q.k IN (nan, 1.)
ORDER BY ALL
SETTINGS join_algorithm = 'full_sorting_merge';

WITH
    (SELECT groupArraySorted(10)((t.v, q.v))
     FROM prop_asof_nl AS t ASOF JOIN prop_asof_nr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k IN (nan, 1.)
     SETTINGS join_algorithm = 'full_sorting_merge') AS with_pass,
    (SELECT groupArraySorted(10)((t.v, q.v))
     FROM prop_asof_nl AS t ASOF JOIN prop_asof_nr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k IN (nan, 1.)
     SETTINGS join_algorithm = 'full_sorting_merge', query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs float key correctness', with_pass = without_pass;

-- A stateful function in the filter numbers the rows it sees, so copies that remove rows below the join would change it
WITH
    (SELECT count()
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE rowNumberInAllBlocks() < 1000 AND q.sym = 's7'
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_trades AS t ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
     WHERE rowNumberInAllBlocks() < 1000 AND q.sym = 's7'
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof rhs stateful filter', with_pass = without_pass;

-- An input that numbers its rows gets no copy: pruning its read would renumber them
DROP TABLE IF EXISTS prop_asof_sl;
DROP TABLE IF EXISTS prop_asof_sr;
CREATE TABLE prop_asof_sl (k UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (k, ts) SETTINGS index_granularity = 1;
CREATE TABLE prop_asof_sr (k UInt64, z UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO prop_asof_sl VALUES (7, 100);
INSERT INTO prop_asof_sr SELECT number, 99 FROM numbers(10);

WITH
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_sr) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN (SELECT k, rowNumberInAllBlocks() AS ts FROM prop_asof_sr) AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful input rhs where', with_pass = without_pass;

-- The same when the join computes the numbering itself
WITH
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.z + rowNumberInAllBlocks()
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.z + rowNumberInAllBlocks()
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful join condition rhs where', with_pass = without_pass;

-- And when the reader filters the rows by their numbers
WITH
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN (SELECT * FROM prop_asof_sr PREWHERE rowNumberInAllBlocks() >= 2) AS q ON t.k = q.k AND t.ts >= q.z
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN (SELECT * FROM prop_asof_sr PREWHERE rowNumberInAllBlocks() >= 2) AS q ON t.k = q.k AND t.ts >= q.z
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful prewhere rhs where', with_pass = without_pass;

DROP ROW POLICY IF EXISTS prop_asof_sr_policy ON prop_asof_sr;
CREATE ROW POLICY prop_asof_sr_policy ON prop_asof_sr USING rowNumberInAllBlocks() >= 2 TO ALL;
WITH
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.z
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1) AS with_pass,
    (SELECT count()
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.z
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful row policy rhs where', with_pass = without_pass;
DROP ROW POLICY prop_asof_sr_policy ON prop_asof_sr;

-- `sleepEachRow` throws `TOO_SLOW` by the number of rows it sees: 1 = nothing is copied below the filter
SELECT 'asof side effect filter not copied',
       countIf(explain LIKE '%ilter column:%sym = %s7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_trades AS t
    ASOF JOIN prop_asof_quotes AS q ON t.sym = q.sym AND t.ts >= q.ts
    WHERE sleepEachRow(0.3) = 0 AND q.sym = 's7'
    SETTINGS join_algorithm = 'hash'
);

-- Only the side without it gets a copy
SELECT 'asof side effect input rhs where',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN (SELECT k, toUInt64(sleepEachRow(0.3)) AS ts FROM prop_asof_sr) AS q
              ON t.k = q.k AND t.ts >= q.ts WHERE q.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN (SELECT k, z AS ts FROM prop_asof_sr) AS q
              ON t.k = q.k AND t.ts >= q.ts WHERE q.k = 7 SETTINGS join_algorithm = 'hash'));

SELECT 'asof side effect read filters and join rhs where',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN (SELECT * FROM prop_asof_sr PREWHERE sleepEachRow(0.3) = 0) AS q
              ON t.k = q.k AND t.ts >= q.z WHERE q.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN (SELECT * FROM prop_asof_sr WHERE sleepEachRow(0.3) = 0) AS q
              ON t.k = q.k AND t.ts >= q.z WHERE q.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q
              ON t.k = q.k AND t.ts >= q.z + sleepEachRow(0.3) WHERE q.k = 7 SETTINGS join_algorithm = 'hash'));

CREATE ROW POLICY prop_asof_sr_policy ON prop_asof_sr USING sleepEachRow(0.3) = 0 TO ALL;
SELECT 'asof side effect row policy rhs where',
       countIf(explain LIKE '%ilter column:%k = 7%')
FROM (
    EXPLAIN PLAN actions=1
    SELECT count()
    FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.z
    WHERE q.k = 7
    SETTINGS join_algorithm = 'full_sorting_merge'
);
DROP ROW POLICY prop_asof_sr_policy ON prop_asof_sr;

-- And when the reader numbers the rows to fill a column the part does not have
ALTER TABLE prop_asof_sr ADD COLUMN ts UInt64 DEFAULT rowNumberInAllBlocks();
WITH
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof stateful default rhs where', with_pass = without_pass;

-- Or with the number of rows in its block
ALTER TABLE prop_asof_sr ADD COLUMN bs UInt64 DEFAULT blockSize();
WITH
    (SELECT sum(q.bs)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.bs
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1) AS with_pass,
    (SELECT sum(q.bs)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q ON t.k = q.k AND t.ts >= q.bs
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof non-deterministic default rhs where', with_pass = without_pass;

-- Or with a function whose evaluations are observable: only the side without it gets a copy
ALTER TABLE prop_asof_sr ADD COLUMN se UInt64 DEFAULT sleepEachRow(0);
SELECT 'asof side effect default rhs where',
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q
              ON t.k = q.k AND t.ts >= q.se WHERE q.k = 7 SETTINGS join_algorithm = 'hash')),
       (SELECT countIf(explain LIKE '%ilter column:%k = 7%')
        FROM (EXPLAIN PLAN actions=1
              SELECT count() FROM prop_asof_sl AS t ASOF JOIN prop_asof_sr AS q
              ON t.k = q.k AND t.ts >= q.z WHERE q.k = 7 SETTINGS join_algorithm = 'hash'));

-- A pending mutation applied on the fly computes `MATERIALIZED` columns again, here numbering the rows
DROP TABLE IF EXISTS prop_asof_mr;
CREATE TABLE prop_asof_mr (k UInt64, x UInt64, ts UInt64 MATERIALIZED x + rowNumberInAllBlocks())
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO prop_asof_mr (k, x) SELECT number, 0 FROM numbers(10);
SYSTEM STOP MERGES prop_asof_mr;
ALTER TABLE prop_asof_mr UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0;
WITH
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_mr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, apply_mutations_on_fly = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_mr AS q ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, apply_mutations_on_fly = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof mutation on the fly rhs where', with_pass = without_pass;

-- A pending mutation that cannot be applied on the fly fails only the reads of the parts it changes
DROP TABLE IF EXISTS prop_asof_pl;
DROP TABLE IF EXISTS prop_asof_pr;
CREATE TABLE prop_asof_pl (k UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (k, ts);
CREATE TABLE prop_asof_pr (k UInt64, ts UInt64) ENGINE = MergeTree PARTITION BY intDiv(k, 10) ORDER BY k;
INSERT INTO prop_asof_pl VALUES (17, 100);
INSERT INTO prop_asof_pr SELECT number, number FROM numbers(20);
SYSTEM STOP MERGES prop_asof_pr;
ALTER TABLE prop_asof_pr UPDATE ts = rand() IN PARTITION 0 WHERE 1 SETTINGS mutations_sync = 0;
SELECT 'asof mutation not applicable on the fly rhs where',
       (SELECT count() FROM prop_asof_pl AS t ASOF JOIN (SELECT * FROM prop_asof_pr WHERE k >= 10) AS q
        ON t.k = q.k AND t.ts >= q.ts WHERE q.k = 17 SETTINGS join_algorithm = 'hash', apply_mutations_on_fly = 1),
       (SELECT count() FROM prop_asof_pl AS t ALL INNER JOIN (SELECT * FROM prop_asof_pr WHERE k >= 10) AS q
        ON t.k = q.k WHERE q.k = 17 SETTINGS apply_mutations_on_fly = 1);

-- An absolute `SAMPLE` size or offset is turned into a fraction of the rows the primary key keeps
DROP TABLE IF EXISTS prop_asof_smp;
CREATE TABLE prop_asof_smp (k UInt64, h UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (k, h) SAMPLE BY h SETTINGS index_granularity = 1;
INSERT INTO prop_asof_smp SELECT number % 10, number * 18446744073709551, number FROM numbers(1000);
WITH
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_smp AS q SAMPLE 10 ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_smp AS q SAMPLE 10 ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'hash', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof absolute sample rhs where', with_pass = without_pass;
WITH
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_smp AS q SAMPLE 0.01 OFFSET 10 ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1) AS with_pass,
    (SELECT sum(q.ts)
     FROM prop_asof_sl AS t ASOF JOIN prop_asof_smp AS q SAMPLE 0.01 OFFSET 10 ON t.k = q.k AND t.ts >= q.ts
     WHERE q.k = 7
     SETTINGS join_algorithm = 'full_sorting_merge', max_threads = 1, query_plan_propagate_predicate_across_join = 0) AS without_pass
SELECT 'asof absolute sample offset rhs where', with_pass = without_pass;

DROP TABLE prop_asof_trades;
DROP TABLE prop_asof_quotes;
DROP TABLE prop_asof_fl;
DROP TABLE prop_asof_fr;
DROP TABLE prop_asof_nl;
DROP TABLE prop_asof_nr;
DROP TABLE prop_asof_sl;
DROP TABLE prop_asof_sr;
DROP TABLE prop_asof_mr;
DROP TABLE prop_asof_pl;
DROP TABLE prop_asof_pr;
DROP TABLE prop_asof_smp;
