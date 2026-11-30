-- Tags: no-random-settings, no-parallel-replicas, no-parallel
-- no-random-settings: the values of `rowNumberInAllBlocks` depend on the order the rows are read in.
-- no-parallel-replicas: `rowNumberInAllBlocks` counts only the rows of the local read.
-- no-parallel: creates a global user with a fixed name

-- A stateful function must see the same rows with and without `optimize_move_to_prewhere`.

SET max_threads = 1;

DROP TABLE IF EXISTS t_prewhere_stateful;
CREATE TABLE t_prewhere_stateful (a UInt64, b String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful SELECT number, toString(number) FROM numbers(10);

SELECT '-- stateful function in a subquery';
SELECT * FROM (SELECT rowNumberInAllBlocks() AS n, a, b FROM t_prewhere_stateful) WHERE a > 6 ORDER BY a;
SELECT * FROM (SELECT rowNumberInAllBlocks() AS n, a, b FROM t_prewhere_stateful) WHERE a > 6 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- stateful function in the condition';
SELECT a, b FROM t_prewhere_stateful WHERE rowNumberInAllBlocks() >= 2 AND a % 2 = 0 ORDER BY a;
SELECT a, b FROM t_prewhere_stateful WHERE rowNumberInAllBlocks() >= 2 AND a % 2 = 0 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- stateful filter over a filtered subquery';
SELECT a FROM (SELECT a FROM t_prewhere_stateful WHERE a % 2 = 0) WHERE rowNumberInAllBlocks() < 3 ORDER BY a;
SELECT a FROM (SELECT a FROM t_prewhere_stateful WHERE a % 2 = 0) WHERE rowNumberInAllBlocks() < 3 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- stateful function in a lambda with an expensive function';
-- The AI branch is never taken, so no AI provider is called.
SELECT a, n FROM
(
    SELECT a, arrayMap(x -> if(x = 100, toUInt32(aiFilter(toString(x), 'test')),
        runningConcurrency(toDateTime(x), toDateTime(x + 100))), [a]) AS n
    FROM t_prewhere_stateful
)
WHERE a >= 5 ORDER BY a;
SELECT a, n FROM
(
    SELECT a, arrayMap(x -> if(x = 100, toUInt32(aiFilter(toString(x), 'test')),
        runningConcurrency(toDateTime(x), toDateTime(x + 100))), [a]) AS n
    FROM t_prewhere_stateful
)
WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful;

DROP TABLE IF EXISTS t_prewhere_stateful_default;
CREATE TABLE t_prewhere_stateful_default (a UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful_default SELECT number FROM numbers(10);
ALTER TABLE t_prewhere_stateful_default ADD COLUMN n UInt64 DEFAULT rowNumberInAllBlocks();
ALTER TABLE t_prewhere_stateful_default ADD COLUMN m UInt64 DEFAULT n + 100;
ALTER TABLE t_prewhere_stateful_default ADD COLUMN tup Tuple(x UInt64, y String) DEFAULT tuple(rowNumberInAllBlocks(), 'z');

SELECT '-- stateful default of a missing column';
SELECT n FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a;
SELECT n FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;
SELECT m FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a;
SELECT m FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;
SELECT tup.x FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a;
SELECT tup.x FROM t_prewhere_stateful_default WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_default;

DROP TABLE IF EXISTS t_prewhere_stateful_dropped;
CREATE TABLE t_prewhere_stateful_dropped (a UInt64, n UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful_dropped SELECT number, 0 FROM numbers(10);
SYSTEM STOP MERGES t_prewhere_stateful_dropped;
SET mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_prewhere_stateful_dropped DROP COLUMN n;
ALTER TABLE t_prewhere_stateful_dropped ADD COLUMN n UInt64 DEFAULT rowNumberInAllBlocks();

SELECT '-- stateful default of a column dropped by a pending mutation';
SELECT n FROM t_prewhere_stateful_dropped WHERE a >= 5 ORDER BY a SETTINGS apply_mutations_on_fly = 1;
SELECT n FROM t_prewhere_stateful_dropped WHERE a >= 5 ORDER BY a SETTINGS apply_mutations_on_fly = 1, optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_dropped;

DROP TABLE IF EXISTS t_prewhere_stateful_deprecated;
CREATE TABLE t_prewhere_stateful_deprecated (a UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful_deprecated SELECT number FROM numbers(10);
SET allow_deprecated_error_prone_window_functions = 1;
ALTER TABLE t_prewhere_stateful_deprecated ADD COLUMN n Int64 DEFAULT runningDifference(a);
SET allow_deprecated_error_prone_window_functions = 0;

SELECT '-- stateful default whose function is disabled by the current settings';
SELECT n FROM t_prewhere_stateful_deprecated WHERE a >= 5 ORDER BY a;
SELECT n FROM t_prewhere_stateful_deprecated WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_deprecated;

DROP TABLE IF EXISTS t_prewhere_stateful_renamed;
CREATE TABLE t_prewhere_stateful_renamed (a UInt64, n UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful_renamed SELECT number, 999 FROM numbers(10);
ALTER TABLE t_prewhere_stateful_renamed ADD COLUMN c UInt64 DEFAULT rowNumberInAllBlocks();
SYSTEM STOP MERGES t_prewhere_stateful_renamed;
ALTER TABLE t_prewhere_stateful_renamed RENAME COLUMN n TO old_n, RENAME COLUMN c TO n;

SELECT '-- stateful default of a column renamed by a pending mutation';
SELECT n FROM t_prewhere_stateful_renamed WHERE a >= 5 ORDER BY a SETTINGS apply_mutations_on_fly = 1;
SELECT n FROM t_prewhere_stateful_renamed WHERE a >= 5 ORDER BY a SETTINGS apply_mutations_on_fly = 1, optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_renamed;

DROP TABLE IF EXISTS t_prewhere_stateful_nullable;
CREATE TABLE t_prewhere_stateful_nullable (a UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_prewhere_stateful_nullable SELECT number, NULL FROM numbers(10);
SYSTEM STOP MERGES t_prewhere_stateful_nullable;
ALTER TABLE t_prewhere_stateful_nullable MODIFY COLUMN n UInt64 DEFAULT rowNumberInAllBlocks();

SELECT '-- stateful default used by a pending conversion from Nullable';
SELECT n FROM t_prewhere_stateful_nullable WHERE a >= 5 ORDER BY a;
SELECT n FROM t_prewhere_stateful_nullable WHERE a >= 5 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_nullable;

DROP TABLE IF EXISTS t_prewhere_stateful_excluded;
CREATE TABLE t_prewhere_stateful_excluded (p UInt64, n UInt64 DEFAULT 0, b String) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_prewhere_stateful_excluded SELECT number % 2, number, toString(number) FROM numbers(10);
SYSTEM STOP MERGES t_prewhere_stateful_excluded;
ALTER TABLE t_prewhere_stateful_excluded UPDATE n = rand() IN PARTITION 0 WHERE 1;

SELECT '-- pending mutation that cannot be applied on fly in a partition the query does not read';
SELECT p, n, b FROM t_prewhere_stateful_excluded WHERE p = 1 ORDER BY n SETTINGS apply_mutations_on_fly = 1;
SELECT p, n, b FROM t_prewhere_stateful_excluded WHERE p = 1 ORDER BY n SETTINGS apply_mutations_on_fly = 1, optimize_move_to_prewhere = 0;

DROP TABLE t_prewhere_stateful_excluded;

DROP TABLE IF EXISTS t_prewhere_stateful_projection;
CREATE TABLE t_prewhere_stateful_projection (a UInt64, b String, PROJECTION p (SELECT * ORDER BY a))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_prewhere_stateful_projection SELECT number, toString(number) FROM numbers(10);

SELECT '-- stateful function with a normal projection';
SELECT * FROM (SELECT rowNumberInAllBlocks() AS n, a, b FROM t_prewhere_stateful_projection) WHERE a > 6 ORDER BY a;
SELECT * FROM (SELECT rowNumberInAllBlocks() AS n, a, b FROM t_prewhere_stateful_projection) WHERE a > 6 ORDER BY a
SETTINGS optimize_use_projections = 0;
SELECT a FROM (SELECT a FROM t_prewhere_stateful_projection WHERE a % 2 = 0) WHERE rowNumberInAllBlocks() < 3 ORDER BY a
SETTINGS enable_multiple_prewhere_read_steps = 0;
SELECT a FROM (SELECT a FROM t_prewhere_stateful_projection WHERE a % 2 = 0) WHERE rowNumberInAllBlocks() < 3 ORDER BY a
SETTINGS enable_multiple_prewhere_read_steps = 0, optimize_use_projections = 0;

ALTER TABLE t_prewhere_stateful_projection ADD COLUMN n UInt64 DEFAULT rowNumberInAllBlocks();

SELECT '-- stateful default of a missing column with a normal projection';
SELECT a, n FROM t_prewhere_stateful_projection WHERE a >= 5 ORDER BY a;
SELECT a, n FROM t_prewhere_stateful_projection WHERE a >= 5 ORDER BY a SETTINGS optimize_use_projections = 0;

DROP TABLE t_prewhere_stateful_projection;

DROP TABLE IF EXISTS t_prewhere_stateful_pruned;
CREATE TABLE t_prewhere_stateful_pruned (p UInt64, a UInt64, n UInt64 DEFAULT rowNumberInAllBlocks())
ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_prewhere_stateful_pruned (p, a, n) SELECT number % 2, number, 7 FROM numbers(10);
SYSTEM STOP MERGES t_prewhere_stateful_pruned;
ALTER TABLE t_prewhere_stateful_pruned CLEAR COLUMN n IN PARTITION 0 SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT '-- stateful default of a column missing only in a partition the query does not read';
SELECT p, a, n FROM t_prewhere_stateful_pruned WHERE p = 1 AND a > 2 ORDER BY a;
SELECT p, a, n FROM t_prewhere_stateful_pruned WHERE p = 1 AND a > 2 ORDER BY a SETTINGS optimize_move_to_prewhere = 0;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT p, a, n FROM t_prewhere_stateful_pruned WHERE p = 1 AND a > 2)
WHERE explain LIKE '%Prewhere filter column%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT p, a, n FROM t_prewhere_stateful_pruned WHERE a > 2)
WHERE explain LIKE '%Prewhere filter column%';

DROP TABLE t_prewhere_stateful_pruned;

DROP TABLE IF EXISTS t_prewhere_stateful_pk_pruned;
CREATE TABLE t_prewhere_stateful_pk_pruned (p UInt64, a UInt64, n UInt8 DEFAULT aiFilter(toString(a), 'test'))
ENGINE = MergeTree PARTITION BY p ORDER BY a;
INSERT INTO t_prewhere_stateful_pk_pruned (p, a, n) SELECT intDiv(number, 5), number, 7 FROM numbers(10);
SYSTEM STOP MERGES t_prewhere_stateful_pk_pruned;
ALTER TABLE t_prewhere_stateful_pk_pruned CLEAR COLUMN n IN PARTITION 0 SETTINGS mutations_sync = 0, alter_sync = 0;

DROP USER IF EXISTS u_05837;
CREATE USER u_05837 IDENTIFIED WITH no_password;
GRANT SELECT ON t_prewhere_stateful_pk_pruned TO u_05837;

SELECT '-- default the user has no privilege for, of a column missing only in a part the primary key skips';
EXECUTE AS u_05837 SELECT a, n FROM t_prewhere_stateful_pk_pruned WHERE a >= 5 ORDER BY a
SETTINGS query_plan_optimize_lazy_materialization = 0;
EXECUTE AS u_05837 SELECT a, n FROM t_prewhere_stateful_pk_pruned WHERE a >= 5 ORDER BY a
SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_lazy_materialization = 0;

DROP USER u_05837;
DROP TABLE t_prewhere_stateful_pk_pruned;
