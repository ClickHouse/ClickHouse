-- Tags: no-replicated-database
-- Tag no-replicated-database: a hypothetical index lives in the session, it is not replicated

-- `EXPLAIN WHATIF` reports a candidate skip index as `not_applicable` when the index condition
-- cannot prune the predicate on its own, and it tells two such cases apart: an `OR` that mixes the
-- candidate column with another column, which the real read combines under
-- `use_skip_indexes_for_disjunctions` but the estimate does not model, and a predicate the
-- candidate simply does not constrain.
-- Expected behaviour: src/Storages/MergeTree/WhatIf/WhatIfEstimator.cpp:275-294 and the description
-- of `use_skip_indexes_for_disjunctions` in src/Core/Settings.cpp.
--
-- Each row counts the lines of one `EXPLAIN WHATIF` report: candidates reported `not_applicable`,
-- candidates whose reason names the disjunction, candidates whose reason is the plain
-- `always unknown or true`.

DROP TABLE IF EXISTS t_whatif_disj;

CREATE TABLE t_whatif_disj (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

-- `b` is clustered, so a minmax index on it prunes `b = <const>`; `c` cycles through every granule.
INSERT INTO t_whatif_disj SELECT number, intDiv(number, 100), number % 7 FROM numbers(10000);

CREATE HYPOTHETICAL INDEX idx_b ON t_whatif_disj (b) TYPE minmax GRANULARITY 1;

-- The candidate column `b` is on one side of the `OR` and the non-indexed `c` on the other,
-- and `b % 3 = 1` is not a condition minmax can evaluate: mixed disjunction.
SELECT 'A mixed OR at the top' AS label,
       countIf(explain LIKE '%not_applicable%'),
       countIf(explain LIKE '%disjunction%'),
       countIf(explain LIKE '%always unknown or true%')
FROM (EXPLAIN WHATIF SELECT * FROM t_whatif_disj WHERE b % 3 = 1 OR c = 3)
SETTINGS use_skip_indexes_for_disjunctions = 1;

-- The same `OR`, now a conjunct below an `AND`: the analysis descends into the children.
SELECT 'B mixed OR below an AND' AS label,
       countIf(explain LIKE '%not_applicable%'),
       countIf(explain LIKE '%disjunction%'),
       countIf(explain LIKE '%always unknown or true%')
FROM (EXPLAIN WHATIF SELECT * FROM t_whatif_disj WHERE a < 5000 AND (b % 3 = 1 OR c = 3))
SETTINGS use_skip_indexes_for_disjunctions = 1;

-- Both sides of the `OR` are off the candidate column, so nothing is mixed: the plain reason.
SELECT 'C OR without the candidate column' AS label,
       countIf(explain LIKE '%not_applicable%'),
       countIf(explain LIKE '%disjunction%'),
       countIf(explain LIKE '%always unknown or true%')
FROM (EXPLAIN WHATIF SELECT * FROM t_whatif_disj WHERE c % 3 = 1 OR c = 3)
SETTINGS use_skip_indexes_for_disjunctions = 1;

-- The mixed predicate of case A, but the read does not combine indexes under an `OR` either,
-- so the disjunction is not the reason any more.
SELECT 'D mixed OR, disjunctions off' AS label,
       countIf(explain LIKE '%not_applicable%'),
       countIf(explain LIKE '%disjunction%'),
       countIf(explain LIKE '%always unknown or true%')
FROM (EXPLAIN WHATIF SELECT * FROM t_whatif_disj WHERE b % 3 = 1 OR c = 3)
SETTINGS use_skip_indexes_for_disjunctions = 0;

-- Control: the index condition prunes this predicate on its own, so neither reason is reported.
SELECT 'E candidate prunes on its own' AS label,
       countIf(explain LIKE '%not_applicable%'),
       countIf(explain LIKE '%disjunction%'),
       countIf(explain LIKE '%always unknown or true%')
FROM (EXPLAIN WHATIF SELECT * FROM t_whatif_disj WHERE b = 42)
SETTINGS use_skip_indexes_for_disjunctions = 1;

DROP TABLE t_whatif_disj;
