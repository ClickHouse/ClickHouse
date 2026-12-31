-- Test for https://github.com/ClickHouse/ClickHouse/issues/78360
-- A HASHED dictionary that references itself through a Merge table should not deadlock.
-- Previously this would hang forever; now it should produce an error about circular dependency.

CREATE TABLE t0 (c0 Int) ENGINE = Merge(currentDatabase(), 'd1');
CREATE DICTIONARY d1 (c0 Int DEFAULT 1) PRIMARY KEY (c0) SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 't0')) LAYOUT(HASHED()) LIFETIME(1);

SELECT 1 FROM d1; -- { serverError DEADLOCK_AVOIDED }

SYSTEM RELOAD DICTIONARY d1; -- { serverError DEADLOCK_AVOIDED }

DROP DICTIONARY d1;
DROP TABLE t0;

-- Two dictionaries that read each other through Merge tables: each loading waits for the other one, in another thread.
CREATE TABLE t1 (c0 Int) ENGINE = Merge(currentDatabase(), '^d3$');
CREATE TABLE t2 (c0 Int) ENGINE = Merge(currentDatabase(), '^d2$');
CREATE DICTIONARY d2 (c0 Int DEFAULT 1) PRIMARY KEY (c0) SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 't1')) LAYOUT(HASHED()) LIFETIME(0);
CREATE DICTIONARY d3 (c0 Int DEFAULT 1) PRIMARY KEY (c0) SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 't2')) LAYOUT(HASHED()) LIFETIME(0);

SELECT 1 FROM d2; -- { serverError DEADLOCK_AVOIDED }

SYSTEM RELOAD DICTIONARY d3; -- { serverError DEADLOCK_AVOIDED }

DROP DICTIONARY d3;
DROP DICTIONARY d2;
DROP TABLE t2;
DROP TABLE t1;
