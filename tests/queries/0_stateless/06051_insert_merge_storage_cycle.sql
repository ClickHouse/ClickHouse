-- Tags: no-parallel
--       ^^^^^^^^^^^ two `Merge` tables that read each other make a concurrent `SELECT FROM system.tables` fail with `TOO_DEEP_RECURSION`

-- Detect insert loop
CREATE TABLE test_cycle_1 (a Int) Engine=Merge(database(), 'test_cycle.*', test_cycle_2);
CREATE TABLE test_cycle_2 Engine=Merge(database(), 'test_cycle.*', test_cycle_1);
INSERT INTO test_cycle_1 VALUES (1); -- { serverError TOO_DEEP_RECURSION }
DROP TABLE test_cycle_1, test_cycle_2;
