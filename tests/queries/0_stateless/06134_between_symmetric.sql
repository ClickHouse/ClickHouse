-- 1. Basic BETWEEN SYMMETRIC (normal, reversed, equal, boundary, outside)
SELECT 5 BETWEEN SYMMETRIC 1 AND 10;   -- 1
SELECT 5 BETWEEN SYMMETRIC 10 AND 1;   -- 1
SELECT 5 BETWEEN SYMMETRIC 5 AND 5;    -- 1
SELECT 1 BETWEEN SYMMETRIC 10 AND 1;   -- 1 (inclusive lower)
SELECT 10 BETWEEN SYMMETRIC 10 AND 1;  -- 1 (inclusive upper)
SELECT 0 BETWEEN SYMMETRIC 10 AND 1;   -- 0
SELECT 11 BETWEEN SYMMETRIC 10 AND 1;  -- 0

-- 2. NOT BETWEEN SYMMETRIC
SELECT 5 NOT BETWEEN SYMMETRIC 1 AND 10;   -- 0
SELECT 5 NOT BETWEEN SYMMETRIC 10 AND 1;   -- 0
SELECT 5 NOT BETWEEN SYMMETRIC 5 AND 5;    -- 0
SELECT 1 NOT BETWEEN SYMMETRIC 10 AND 1;   -- 0
SELECT 10 NOT BETWEEN SYMMETRIC 10 AND 1;  -- 0
SELECT 0 NOT BETWEEN SYMMETRIC 10 AND 1;   -- 1
SELECT 11 NOT BETWEEN SYMMETRIC 10 AND 1;  -- 1

-- 3. Explicit ASYMMETRIC matches default BETWEEN / NOT BETWEEN
SELECT 5 BETWEEN ASYMMETRIC 1 AND 10;      -- 1
SELECT 5 BETWEEN ASYMMETRIC 10 AND 1;      -- 0
SELECT 5 NOT BETWEEN ASYMMETRIC 1 AND 10;  -- 0
SELECT 5 NOT BETWEEN ASYMMETRIC 10 AND 1;  -- 1

-- 4. Case insensitivity
SELECT 5 between symmetric 10 and 1;       -- 1
SELECT 5 Not Between Symmetric 10 And 1;   -- 0
SELECT 5 between asymmetric 10 and 1;      -- 0

-- 5. Precedence (exercises tryParseOperator path)
SELECT 5 BETWEEN SYMMETRIC 10 AND 1 AND 1 = 1;       -- 1
SELECT 5 BETWEEN SYMMETRIC 10 AND 1 AND 1 = 0;       -- 0
SELECT 0 BETWEEN SYMMETRIC 10 AND 1 OR 5 = 5;        -- 1
SELECT 5 BETWEEN SYMMETRIC 2 * 5 AND 0 + 1;          -- 1
SELECT 1 + 4 BETWEEN SYMMETRIC 12 - 2 AND 1;         -- 1

-- 6. NULL three-valued logic
SELECT NULL BETWEEN SYMMETRIC 1 AND 10;              -- \N
SELECT NULL NOT BETWEEN SYMMETRIC 1 AND 10;          -- \N
SELECT 5 BETWEEN SYMMETRIC 1 AND NULL;               -- \N
SELECT 5 BETWEEN SYMMETRIC 10 AND NULL;              -- \N
SELECT 5 BETWEEN SYMMETRIC NULL AND NULL;            -- \N
SELECT 5 NOT BETWEEN SYMMETRIC 1 AND NULL;           -- \N
SELECT 20 NOT BETWEEN SYMMETRIC 1 AND NULL;          -- \N
SELECT 5 BETWEEN SYMMETRIC 1 AND 10 AND NULL;        -- \N

-- 7. Other types (strings, dates, floats)
SELECT 'b' BETWEEN SYMMETRIC 'c' AND 'a';                              -- 1
SELECT toDate('2026-06-15') BETWEEN SYMMETRIC toDate('2026-12-31') AND toDate('2026-01-01'); -- 1
SELECT 2.5 BETWEEN SYMMETRIC 3.0 AND 2.0;                              -- 1

-- 8. Table / column evaluation (mixed normal & reversed bounds)
CREATE TABLE t_between (id UInt32, x Int32, a Int32, b Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_between VALUES (1, 5, 1, 10), (2, 5, 10, 1), (3, 15, 10, 1), (4, 1, 1, 1);

SELECT id FROM t_between WHERE x BETWEEN SYMMETRIC a AND b ORDER BY id;      -- 1, 2, 4
SELECT id FROM t_between WHERE x NOT BETWEEN SYMMETRIC a AND b ORDER BY id;  -- 3
SELECT id FROM t_between WHERE x BETWEEN ASYMMETRIC a AND b ORDER BY id;     -- 1, 4
DROP TABLE t_between;

-- 9. Nested BETWEEN SYMMETRIC (exercises between_counter)
SELECT (5 BETWEEN SYMMETRIC 10 AND 1) BETWEEN SYMMETRIC 1 AND 0;  -- 1

-- 10. Incomplete syntax must fail
SELECT 5 BETWEEN SYMMETRIC 10; -- { clientError SYNTAX_ERROR }

-- 11. NaN complement semantics (with and without convert_query_to_cnf)
SELECT nan BETWEEN SYMMETRIC 1.0 AND 10.0;                                    -- 0
SELECT nan NOT BETWEEN SYMMETRIC 1.0 AND 10.0;                                -- 1
SELECT nan NOT BETWEEN SYMMETRIC 1.0 AND 10.0 SETTINGS convert_query_to_cnf = 1; -- 1
SELECT 5 BETWEEN SYMMETRIC (-5) AND 5;                                        -- 1

-- 12. Columns named symmetric / asymmetric remain usable as bounds
SELECT 5 BETWEEN symmetric AND 10 FROM (SELECT 1 AS symmetric);               -- 1
SELECT 5 BETWEEN symmetric + 1 AND 10 FROM (SELECT 1 AS symmetric);           -- 1
SELECT 5 BETWEEN asymmetric AND 10 FROM (SELECT 1 AS asymmetric);             -- 1
SELECT 5 NOT BETWEEN symmetric AND 10 FROM (SELECT 1 AS symmetric);           -- 0

-- 13. Constant Date vs String (useDefaultImplementationForConstants = false)
SELECT toDate('2026-06-15') BETWEEN SYMMETRIC '2026-12-31' AND '2026-01-01'; -- 1

-- 14. Nullable tuples & NaN with NULL (useDefaultImplementationForNulls = false)
SELECT tuple(toNullable(2)) BETWEEN SYMMETRIC tuple(1) AND tuple(3);         -- 1
SELECT nan BETWEEN SYMMETRIC 1.0 AND NULL;                                   -- 0

-- 15. Identifier lookahead with word operators & subtraction
SELECT true BETWEEN symmetric LIKE 'x%' AND true FROM (SELECT 'xyz' AS symmetric); -- 1
SELECT 5 BETWEEN `symmetric` - 1 AND 10 FROM (SELECT 6 AS symmetric);                   -- 1
SELECT 1 BETWEEN symmetric <=> 1 AND 2 FROM (SELECT 1 AS symmetric);                      -- 1
SELECT 0 BETWEEN SYMMETRIC -5 AND 5;                                                      -- 1
SELECT 0 NOT BETWEEN SYMMETRIC -5 AND 5;                                                  -- 0
SELECT 5 BETWEEN SYMMETRIC at AND 1 FROM (SELECT 10 AS at);                               -- 1
SELECT [2] BETWEEN SYMMETRIC [3] AND [1];                                                 -- 1

-- 16. MergeTree primary-key pruning with force_primary_key = 1
CREATE TABLE t_between_pk (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_between_pk SELECT number FROM numbers(300);
SELECT id FROM t_between_pk WHERE id BETWEEN SYMMETRIC 20 AND 18 ORDER BY id SETTINGS force_primary_key = 1;
SELECT id FROM t_between_pk WHERE id BETWEEN SYMMETRIC 256 AND 254 ORDER BY id SETTINGS force_primary_key = 1;
DROP TABLE t_between_pk;

-- 17. Mixed Date / DateTime bounds must not drop matching rows during PK pruning
CREATE TABLE t_between_date (d Date) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_between_date VALUES ('2026-01-01'), ('2026-01-02'), ('2026-01-03'), ('2026-01-04');
SELECT d FROM t_between_date WHERE d BETWEEN SYMMETRIC toDate('2026-01-03') AND toDateTime('2026-01-01 00:00:00', 'UTC') ORDER BY d;
DROP TABLE t_between_date;

-- 18. Date PK & partition pruning with force_primary_key / force_index_by_date
CREATE TABLE t_between_part (d Date) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY d;
INSERT INTO t_between_part VALUES ('2026-01-15'), ('2026-02-15'), ('2026-03-15'), ('2026-04-15');
SELECT d FROM t_between_part WHERE d BETWEEN SYMMETRIC '2026-03-31' AND '2026-01-01' ORDER BY d SETTINGS force_primary_key = 1, force_index_by_date = 1;
DROP TABLE t_between_part;
