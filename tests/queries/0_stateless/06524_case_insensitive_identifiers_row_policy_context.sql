-- Tags: long, no-fasttest, no-parallel-replicas
-- long: the thread fuzzer of the flaky check slows down every one of the many small reads.
-- no-fasttest: `transactionLatestSnapshot` needs the transaction log.
-- no-parallel-replicas: every read of `t` becomes a remote read, which needs far more memory than the limit.
-- With `enable_case_insensitive_syntax` a row policy is analyzed in a context of its own. It must live as long as the read:
-- the function keeps its context weakly and is not constant-folded in a distributed query. And it must not outlive the read:
-- the filter is rebuilt for every read of `t` on every step of a recursive CTE.

DROP TABLE IF EXISTS t;
DROP VIEW IF EXISTS v;
CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE VIEW v AS SELECT x FROM t;
INSERT INTO t VALUES (1);

SET enable_case_insensitive_syntax = 1;

CREATE ROW POLICY 06524_v ON v USING transactionLatestSnapshot() >= 0 TO ALL;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), v);
DROP ROW POLICY 06524_v ON v;

CREATE ROW POLICY 06524_t ON t USING transactionLatestSnapshot() >= 0 TO ALL;
SELECT count() FROM remote('127.0.0.1', currentDatabase(), t);
DROP ROW POLICY 06524_t ON t;

CREATE ROW POLICY 06524_t ON t USING x = 1 TO ALL;
WITH RECURSIVE r AS
(
    SELECT toUInt64(0) AS n
    UNION ALL
    SELECT r.n + 1
    FROM r
    CROSS JOIN
    (
        SELECT x FROM
        (
            SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
        )
        LIMIT 1
    ) AS s
    WHERE r.n < 50
)
SELECT max(n) FROM r
SETTINGS max_memory_usage = 10000000;

-- The same for a CTE with `USING KEY`, whose steps are evaluated separately.
WITH RECURSIVE r USING KEY (k) AS
(
    SELECT 1 AS k, toUInt64(0) AS n
    UNION ALL
    SELECT r.k, r.n + 1
    FROM r
    CROSS JOIN
    (
        SELECT x FROM
        (
            SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
            UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t UNION ALL SELECT x FROM t
        )
        LIMIT 1
    ) AS s
    WHERE r.n < 50
)
SELECT max(n) FROM r
SETTINGS max_memory_usage = 10000000, enable_keyed_recursive_cte = 1;

DROP ROW POLICY 06524_t ON t;
DROP VIEW v;
DROP TABLE t;
