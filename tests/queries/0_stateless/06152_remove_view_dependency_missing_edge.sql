-- Tags: no-parallel, no-replicated-database, no-fasttest, no-random-detach
-- Tag no-parallel: the test enables a system-global failpoint of the atomic `POPULATE`, which is on by
--   default, so a concurrent `CREATE MATERIALIZED VIEW ... POPULATE` of another test would hit it too.
-- Tag no-replicated-database: in a `Replicated` database a `CREATE` is an entry of the replicated DDL log
--   and a failed atomic population is not rolled back locally, so the view is left behind there.
-- Tag no-fasttest: the fast test build is compiled without libfiu and has no failpoints.
-- Tag no-random-detach: reattaching `view_2` after the `RENAME` subscribes it again by the source name in its
--   SELECT, to the new `src_2`, which changes the published subscriptions.

-- A materialized view is subscribed to the single table its SELECT reads
-- (docs/reference/statements/create/view.mdx); the views subscribed to a table are published as
-- `system.tables.dependencies_table` (docs/reference/system-tables/tables.mdx). Shutting a view down
-- removes exactly one subscription, looked up by the source name stored in the view's own SELECT.
-- This test covers the two cases in which that lookup finds no such subscription, and asserts that
-- neither of them disturbs the subscriptions of the other views:
--   1. the view was never subscribed - a `CREATE ... POPULATE` that failed before the subscription;
--   2. the source name stored in the view belongs to a different table than the one the subscription was
--      re-keyed to - a plain `RENAME` of a source moves its subscriptions to the new name, while the
--      view's own SELECT keeps the old name.

SET materialized_views_populate_atomically = 1;

-- The test is repeatable against an explicitly selected database (`clickhouse-test --database`), which
-- is not dropped between runs, so it both starts and ends from a clean set of names.
DROP TABLE IF EXISTS view_1;
DROP TABLE IF EXISTS view_2;
DROP TABLE IF EXISTS view_3;
DROP TABLE IF EXISTS view_never_subscribed;
DROP TABLE IF EXISTS src_1;
DROP TABLE IF EXISTS src_2;
DROP TABLE IF EXISTS src_2_renamed;

-- 1) A `CREATE ... POPULATE` that fails before it subscribes its view leaves the source with exactly the
--    subscriptions it had before, and the view that was already subscribed keeps receiving rows.

CREATE TABLE src_1 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW view_1 ENGINE = MergeTree ORDER BY n AS SELECT n FROM src_1;

SYSTEM ENABLE FAILPOINT atomic_populate_fail_before_subscription;

CREATE MATERIALIZED VIEW view_never_subscribed ENGINE = MergeTree ORDER BY n
POPULATE AS SELECT n FROM src_1; -- { serverError FAULT_INJECTED }

-- Every failpoint, not only the one above: a statement of this test that fails unexpectedly must not
-- leave an injection behind for the rest of the suite.
SYSTEM DISABLE ALL FAILPOINTS;

SELECT 'never subscribed view exists:', count()
FROM system.tables WHERE database = currentDatabase() AND name = 'view_never_subscribed';
SELECT 'views subscribed to src_1:', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'src_1';

INSERT INTO src_1 SELECT number FROM numbers(3);
SELECT 'rows in view_1:', count() FROM view_1;

-- 2) Dropping a view whose stored source name has meanwhile been taken by a different table must not
--    touch the subscriptions of that other table.

CREATE TABLE src_2 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW view_2 ENGINE = MergeTree ORDER BY n AS SELECT n FROM src_2;

RENAME TABLE src_2 TO src_2_renamed;
SELECT 'views subscribed to src_2_renamed:', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'src_2_renamed';

-- The freed name is taken by a new table that has its own view.
CREATE TABLE src_2 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW view_3 ENGINE = MergeTree ORDER BY n AS SELECT n FROM src_2;
SELECT 'views subscribed to the new src_2:', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'src_2';

-- `view_2` still names `src_2` in its SELECT, so its shutdown looks up a subscription of the new table
-- of that name, which has none of `view_2`.
DROP TABLE view_2;

SELECT 'view_2 exists after the drop:', count()
FROM system.tables WHERE database = currentDatabase() AND name = 'view_2';
SELECT 'views subscribed to the new src_2 after the drop:', dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 'src_2';

INSERT INTO src_2 SELECT number FROM numbers(2);
SELECT 'rows in view_3:', count() FROM view_3;

DROP TABLE view_1;
DROP TABLE view_3;
DROP TABLE src_1;
DROP TABLE src_2;
DROP TABLE src_2_renamed;
