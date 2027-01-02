-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- Parts written before a column was added to the sorting key do not store it, so readers compute it from its
-- DEFAULT or MATERIALIZED expression. An ALTER can set only an expression that keeps those parts sorted: a constant,
-- a function of the sorting key elements before the column, or a non-decreasing function of the element right after it.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_expr;
DROP TABLE IF EXISTS t_name;
DROP TABLE IF EXISTS t_f;
DROP TABLE IF EXISTS t_n;
DROP TABLE IF EXISTS t_dep;
DROP TABLE IF EXISTS t_b;
DROP TABLE IF EXISTS t_i;
DROP TABLE IF EXISTS t_p;
DROP TABLE IF EXISTS t_v;
DROP TABLE IF EXISTS t_r;
DROP TABLE IF EXISTS t_r_src;
DROP TABLE IF EXISTS t_c;
DROP TABLE IF EXISTS t_al;
DROP TABLE IF EXISTS t_sub;
DROP TABLE IF EXISTS t_sub_dst;
DROP TABLE IF EXISTS t_s;
DROP TABLE IF EXISTS t_s_dst;
DROP TABLE IF EXISTS t_m;
DROP TABLE IF EXISTS t_m4;
DROP TABLE IF EXISTS t_m_lambda;
DROP TABLE IF EXISTS t_m_expr;
DROP TABLE IF EXISTS t_m_desc;
DROP TABLE IF EXISTS t_m_mixed;
DROP TABLE IF EXISTS t_add;

CREATE TABLE t (a UInt32, x UInt32, y UInt32) ENGINE = MergeTree ORDER BY a;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 30, 10), (1, 10, 1);
INSERT INTO t VALUES (2, 5, 5);
ALTER TABLE t ADD COLUMN k UInt32, MODIFY ORDER BY (a, k);
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT x + y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 MATERIALIZED x + y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT rand(); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT a + rand(); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT toUInt32(now()); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT randConstant(); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT arraySum(i -> rand(i), [a]); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A constant, an expression of primary key columns, and a default of a primary key column are allowed.
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT 7;
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT a * 10;
ALTER TABLE t MODIFY COLUMN a UInt32 DEFAULT x + y;
SELECT groupArray((a, k)) FROM (SELECT a, k FROM t ORDER BY a, k);
SELECT groupArray((a, k)) FROM (SELECT a, k FROM t ORDER BY a, k SETTINGS optimize_read_in_order = 0);
SYSTEM START MERGES t;
OPTIMIZE TABLE t FINAL;
SELECT groupArray((a, k)) FROM (SELECT a, k FROM t ORDER BY a, k);

-- Reading the primary key through an ALIAS or EPHEMERAL column is allowed, changing that column afterwards is not.
ALTER TABLE t ADD COLUMN p UInt32 ALIAS a;
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT p;
ALTER TABLE t MODIFY COLUMN p UInt32 ALIAS x + y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN pr UInt32 ALIAS rand();
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT pr; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN e UInt32 EPHEMERAL a;
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT e;
ALTER TABLE t MODIFY COLUMN e UInt32 EPHEMERAL x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t ADD COLUMN et Tuple(q UInt32) EPHEMERAL tuple(a);
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT et.q;
ALTER TABLE t MODIFY COLUMN et Tuple(q UInt32) EPHEMERAL tuple(x); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Neither is giving its name to another column in the same ALTER.
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT p;
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT p, DROP COLUMN p, ADD COLUMN p UInt32 ALIAS x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN p TO p2, RENAME COLUMN pr TO p, MODIFY COLUMN k UInt32 DEFAULT p; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT p, DROP COLUMN p, ADD COLUMN p UInt32 ALIAS a + 1;
ALTER TABLE t DROP COLUMN pr, ADD COLUMN pr UInt32 ALIAS x;

-- The final state of the ALTER decides.
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT x + y, MODIFY COLUMN k REMOVE DEFAULT;
ALTER TABLE t MODIFY COLUMN k UInt32 DEFAULT a;
ALTER TABLE t MODIFY COLUMN k REMOVE DEFAULT;

-- Only `intDiv(a, 10)` is in the sorting key, not `a`.
CREATE TABLE t_expr (a UInt32, x UInt32) ENGINE = MergeTree ORDER BY intDiv(a, 10);
INSERT INTO t_expr SELECT number * 7 % 60, number FROM numbers(60);
ALTER TABLE t_expr ADD COLUMN k UInt32, MODIFY ORDER BY (intDiv(a, 10), k);
ALTER TABLE t_expr MODIFY COLUMN k UInt32 DEFAULT a; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_expr MODIFY COLUMN k UInt32 DEFAULT intDiv(a, 10) % 3;
SELECT 'unsorted', countIf((e, k) < prev), uniqExact(k) FROM
(
    SELECT intDiv(a, 10) AS e, k, lagInFrame((e, k), 1, (e, k)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_expr
);

-- A column named like a primary key expression is not that expression.
CREATE TABLE t_name (a UInt32, `intDiv(a, 10)` UInt32) ENGINE = MergeTree ORDER BY intDiv(a, 10) SETTINGS allow_suspicious_indices = 1;
ALTER TABLE t_name ADD COLUMN k UInt32, MODIFY ORDER BY (intDiv(a, 10), k);
ALTER TABLE t_name MODIFY COLUMN k UInt32 DEFAULT `intDiv(a, 10)`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Rows with equal Float or Nullable primary key values can still differ.
CREATE TABLE t_f (a Float64, x UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_f VALUES (-0., 1), (0., 2);
ALTER TABLE t_f ADD COLUMN k UInt64, MODIFY ORDER BY (a, k);
ALTER TABLE t_f MODIFY COLUMN k UInt64 DEFAULT reinterpretAsUInt64(a); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_f MODIFY COLUMN k UInt64 DEFAULT 1;

CREATE TABLE t_n (a Nullable(UInt32), x UInt32) ENGINE = MergeTree ORDER BY a SETTINGS allow_nullable_key = 1;
ALTER TABLE t_n ADD COLUMN k UInt32, MODIFY ORDER BY (a, k);
ALTER TABLE t_n MODIFY COLUMN k UInt32 DEFAULT assumeNotNull(a); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Changing the default of a primary key column, or of what it reads, keeps an allowed expression allowed.
CREATE TABLE t_dep (a UInt32 DEFAULT x + 1, x UInt32) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_dep ADD COLUMN k UInt32, MODIFY ORDER BY (a, k);
ALTER TABLE t_dep MODIFY COLUMN k UInt32 DEFAULT a * 2;
ALTER TABLE t_dep MODIFY COLUMN x UInt32 DEFAULT 5;
ALTER TABLE t_dep MODIFY COLUMN a UInt32 DEFAULT x + 2;

-- The sorting key columns before the column can be read too, but no column outside the sorting key.
CREATE TABLE t_b (a UInt32, x UInt32) ENGINE = MergeTree ORDER BY a;
SYSTEM STOP MERGES t_b;
INSERT INTO t_b VALUES (1, 30), (1, 10), (2, 5);
ALTER TABLE t_b ADD COLUMN b UInt32, MODIFY ORDER BY (a, b);
INSERT INTO t_b (a, x, b) VALUES (1, 7, 9), (1, 8, 3);
ALTER TABLE t_b ADD COLUMN k UInt32, MODIFY ORDER BY (a, b, k);
ALTER TABLE t_b MODIFY COLUMN b UInt32 DEFAULT a;
ALTER TABLE t_b MODIFY COLUMN k UInt32 DEFAULT b;
ALTER TABLE t_b MODIFY COLUMN x UInt32 DEFAULT a;
ALTER TABLE t_b MODIFY COLUMN k UInt32 DEFAULT x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT groupArray((a, b, k)) FROM (SELECT a, b, k FROM t_b ORDER BY a, b, k);
SYSTEM START MERGES t_b;
OPTIMIZE TABLE t_b FINAL;
SELECT groupArray((a, b, k)) FROM (SELECT a, b, k FROM t_b ORDER BY a, b, k);

CREATE TABLE t_i (a UInt32, c UInt32) ENGINE = MergeTree ORDER BY (a, c) PRIMARY KEY a;
INSERT INTO t_i VALUES (1, 1), (1, 2);
ALTER TABLE t_i ADD COLUMN k Int64, MODIFY ORDER BY (a, k, c);
ALTER TABLE t_i MODIFY COLUMN k Int64 DEFAULT -c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Every part stores partition key columns, but a part attached from another engine can lack the engine's columns.
CREATE TABLE t_p (a UInt32, d Date, x UInt32) ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY (a, d) PRIMARY KEY a;
ALTER TABLE t_p MODIFY COLUMN d Date DEFAULT toDate(x);
CREATE TABLE t_v (a UInt32, x UInt32, s Int8, v UInt32) ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY a;
ALTER TABLE t_v MODIFY COLUMN v UInt32 DEFAULT x + 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_r_src (a UInt32, x UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_r_src VALUES (1, 30), (1, 10);
ALTER TABLE t_r_src ADD COLUMN v UInt32, ADD COLUMN d UInt8, MODIFY ORDER BY (a, v, d);
CREATE TABLE t_r (a UInt32, x UInt32, v UInt32, d UInt8) ENGINE = ReplacingMergeTree(v, d) ORDER BY (a, v, d) PRIMARY KEY a;
ALTER TABLE t_r ATTACH PARTITION tuple() FROM t_r_src;
ALTER TABLE t_r MODIFY COLUMN v UInt32 DEFAULT x + 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_r MODIFY COLUMN d UInt8 DEFAULT x % 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_c (a UInt32, x UInt32, p UInt32 ALIAS a, s Int8 DEFAULT if(p > 0, 1, -1)) ENGINE = CollapsingMergeTree(s) ORDER BY (a, s) PRIMARY KEY a;
ALTER TABLE t_c MODIFY COLUMN p UInt32 ALIAS x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- An expression that breaks the rule can come from CREATE. It can be replaced only with one that does not.
CREATE TABLE t_s (a UInt32, k UInt32 DEFAULT x, x UInt32) ENGINE = MergeTree ORDER BY (a, k) PRIMARY KEY a;
INSERT INTO t_s (a, k, x) VALUES (1, 10, 30), (1, 20, 10);
ALTER TABLE t_s MODIFY COLUMN k UInt32 DEFAULT x + 1; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_s MODIFY COLUMN k UInt32 DEFAULT x COMMENT 'the same expression';
ALTER TABLE t_s MODIFY COLUMN x UInt32 DEFAULT 3;
INSERT INTO t_s (a) VALUES (1);
ALTER TABLE t_s MODIFY COLUMN k UInt32 DEFAULT a;
INSERT INTO t_s (a) VALUES (1);
SELECT groupArray((a, k)) FROM (SELECT a, k FROM t_s ORDER BY a, k);

-- `x - x` breaks the rule too, but is constant, so the attached part is sorted until the expression changes to `x`.
CREATE TABLE t_s_dst (a UInt32, x UInt32, v UInt32 DEFAULT x - x, d UInt8) ENGINE = MergeTree ORDER BY (a, v, d) PRIMARY KEY a;
ALTER TABLE t_s_dst ATTACH PARTITION tuple() FROM t_r_src;
ALTER TABLE t_s_dst MODIFY COLUMN v UInt32 DEFAULT x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- No part stores ALIAS and EPHEMERAL columns, so changing one of them changes the expression that reads it.
CREATE TABLE t_al (a UInt32, x UInt32, q UInt32 ALIAS x - x, p UInt32 ALIAS q, e UInt32 EPHEMERAL x - x, i UInt32 EPHEMERAL, u UInt32 ALIAS x,
    v UInt32 DEFAULT p + arraySum(u -> u, [e]) + length(toString(i)) - 1, d UInt8) ENGINE = MergeTree ORDER BY (a, v, d) PRIMARY KEY a;
ALTER TABLE t_al ATTACH PARTITION tuple() FROM t_r_src;
ALTER TABLE t_al MODIFY COLUMN p UInt32 ALIAS x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_al MODIFY COLUMN q UInt32 ALIAS x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_al MODIFY COLUMN q UInt32 DEFAULT x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_al MODIFY COLUMN e UInt32 EPHEMERAL x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_al MODIFY COLUMN i String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_al MODIFY COLUMN u UInt32 ALIAS x + 1;
-- A new name does not change the values.
ALTER TABLE t_al RENAME COLUMN x TO y, RENAME COLUMN p TO p2, MODIFY COLUMN v UInt32 DEFAULT p2 + arraySum(u -> u, [e]) + length(toString(i)) - 1;
SELECT groupArray((a, v)) FROM (SELECT a, v FROM t_al ORDER BY a, v);
-- For the parts that do not store `v`, this default is a function of `a`.
ALTER TABLE t_al MODIFY COLUMN e UInt32 EPHEMERAL a * 10, MODIFY COLUMN v UInt32 DEFAULT e + length(toString(i));
SELECT groupArray((a, v)) FROM (SELECT a, v FROM t_al ORDER BY a, v);
ALTER TABLE t_al MODIFY COLUMN i String EPHEMERAL;
ALTER TABLE t_al MODIFY COLUMN i String EPHEMERAL toString(y); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT groupArray((a, v)) FROM (SELECT a, v FROM t_al ORDER BY a, v);

-- Key elements that are not the bare column.
CREATE TABLE t_sub (a UInt32, x UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_sub VALUES (1, 30), (1, 10);
ALTER TABLE t_sub ADD COLUMN t Tuple(p UInt32, q UInt32), ADD COLUMN k UInt32, MODIFY ORDER BY (a, t.p, k % 2);
ALTER TABLE t_sub MODIFY COLUMN t Tuple(p UInt32, q UInt32) DEFAULT tuple(x, x); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_sub_dst (a UInt32, x UInt32, t Tuple(p UInt32, q UInt32) DEFAULT tuple(a, x), k UInt32 DEFAULT x * 2)
    ENGINE = MergeTree ORDER BY (a, t.p, k % 2) PRIMARY KEY a;
ALTER TABLE t_sub_dst ATTACH PARTITION tuple() FROM t_sub;
ALTER TABLE t_sub_dst MODIFY COLUMN t Tuple(p UInt32, q UInt32) DEFAULT tuple(x, x); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_sub_dst MODIFY COLUMN k UInt32 DEFAULT x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A non-decreasing function of the element right after the column keeps the order.
CREATE TABLE t_m (a UInt32, c Int32) ENGINE = MergeTree ORDER BY (a, c) PRIMARY KEY a;
SYSTEM STOP MERGES t_m;
INSERT INTO t_m SELECT number % 2, number * 7 % 60 - 30 FROM numbers(60);
ALTER TABLE t_m ADD COLUMN k Int32, MODIFY ORDER BY (a, k, c);
ALTER TABLE t_m MODIFY COLUMN k Int32 DEFAULT c % 10; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m MODIFY COLUMN k Int32 DEFAULT -c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- Increasing for all values but the minimum of `Int32`, where `-c` overflows.
ALTER TABLE t_m MODIFY COLUMN k Int32 DEFAULT intDiv(-c, -10); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m MODIFY COLUMN k Int32 DEFAULT intDiv(c, 10);
INSERT INTO t_m (a, k, c) SELECT number % 2, number % 5 - 2, number FROM numbers(20);
SELECT 'unsorted', countIf((a, k, c) < prev), uniqExact(k) FROM
(
    SELECT a, k, c, lagInFrame((a, k, c), 1, (a, k, c)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_m
);
SYSTEM START MERGES t_m;
OPTIMIZE TABLE t_m FINAL;
SELECT 'unsorted after merge', countIf((a, k, c) < prev), uniqExact(k), uniqExact(_part) FROM
(
    SELECT a, k, c, _part, lagInFrame((a, k, c), 1, (a, k, c)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_m
);

-- A function of a further element does not.
CREATE TABLE t_m4 (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY (a, b, c) PRIMARY KEY a;
ALTER TABLE t_m4 ADD COLUMN k UInt32, MODIFY ORDER BY (a, k, b, c);
ALTER TABLE t_m4 MODIFY COLUMN k UInt32 DEFAULT c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m4 MODIFY COLUMN k UInt32 DEFAULT b;

-- The argument `k` of the lambda is not the column.
CREATE TABLE t_m_lambda (a UInt32, k UInt32, c UInt32) ENGINE = MergeTree ORDER BY (a, arraySum(k -> k, [a]), k, c) PRIMARY KEY a;
ALTER TABLE t_m_lambda MODIFY COLUMN k UInt32 DEFAULT c;

-- The element after the column can be an expression.
CREATE TABLE t_m_expr (a UInt32, ts DateTime('UTC')) ENGINE = MergeTree ORDER BY (a, toStartOfHour(ts)) PRIMARY KEY a;
INSERT INTO t_m_expr SELECT number % 2, toDateTime('2020-01-01 00:00:00', 'UTC') + number * 7 % 60 * 2000000 FROM numbers(60);
ALTER TABLE t_m_expr ADD COLUMN k UInt32, MODIFY ORDER BY (a, k, toStartOfHour(ts));
ALTER TABLE t_m_expr MODIFY COLUMN k UInt32 DEFAULT toHour(ts); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m_expr MODIFY COLUMN k UInt32 DEFAULT toHour(toStartOfHour(ts)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m_expr MODIFY COLUMN k UInt32 DEFAULT toYear(toStartOfHour(ts));
SELECT 'unsorted', countIf((a, k, h) < prev), uniqExact(k) FROM
(
    SELECT a, k, toStartOfHour(ts) AS h, lagInFrame((a, k, h), 1, (a, k, h)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_m_expr
);

-- The two elements have to be sorted in the same direction.
CREATE TABLE t_m_desc (a UInt32, k Int64, c Int32) ENGINE = MergeTree ORDER BY (a, k DESC, c DESC) PRIMARY KEY a SETTINGS allow_experimental_reverse_key = 1;
ALTER TABLE t_m_desc MODIFY COLUMN k Int64 DEFAULT -c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m_desc MODIFY COLUMN k Int64 DEFAULT intDiv(c, 10);
CREATE TABLE t_m_mixed (a UInt32, k Int64, c Int32) ENGINE = MergeTree ORDER BY (a, k DESC, c) PRIMARY KEY a SETTINGS allow_experimental_reverse_key = 1;
ALTER TABLE t_m_mixed MODIFY COLUMN k Int64 DEFAULT intDiv(c, 10); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_m_mixed MODIFY COLUMN k Int64 DEFAULT -c; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The same rule for a column that the ALTER adds to the table and to the sorting key.
CREATE TABLE t_add (a UInt32, c UInt32, x UInt32) ENGINE = MergeTree ORDER BY (a, c) PRIMARY KEY a;
SYSTEM STOP MERGES t_add;
INSERT INTO t_add SELECT number % 2, number * 7 % 60, number * 11 % 60 FROM numbers(60);
ALTER TABLE t_add ADD COLUMN k UInt32 DEFAULT x, MODIFY ORDER BY (a, k, c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_add ADD COLUMN k UInt32 MATERIALIZED c % 10, MODIFY ORDER BY (a, k, c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_add ADD COLUMN k UInt32 DEFAULT intDiv(c, 10), MODIFY ORDER BY (a, k % 3, c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_add ADD COLUMN k DateTime DEFAULT now(), MODIFY ORDER BY (a, k, c); -- { serverError BAD_ARGUMENTS }
-- The conversion to the type of the column can break the order too.
ALTER TABLE t_add ADD COLUMN k UInt8 DEFAULT c, MODIFY ORDER BY (a, k, c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_add
    ADD COLUMN k UInt32 DEFAULT intDiv(c, 10),
    ADD COLUMN s String DEFAULT 'const',
    ADD COLUMN m UInt32 MATERIALIZED c % 10 + k,
    MODIFY ORDER BY (a, s, k, c, m);
INSERT INTO t_add (a, c, x, k, s) SELECT number % 2, number, number, number % 5, 'other' FROM numbers(20);
SELECT 'unsorted', countIf((a, s, k, c, m) < prev), uniqExact(k), uniqExact(s), uniqExact(m) FROM
(
    SELECT a, s, k, c, m, lagInFrame((a, s, k, c, m), 1, (a, s, k, c, m)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_add
);
SYSTEM START MERGES t_add;
OPTIMIZE TABLE t_add FINAL;
SELECT 'unsorted after merge', countIf((a, s, k, c, m) < prev), uniqExact(k), uniqExact(s), uniqExact(m), uniqExact(_part) FROM
(
    SELECT a, s, k, c, m, _part, lagInFrame((a, s, k, c, m), 1, (a, s, k, c, m)) OVER (PARTITION BY _part ORDER BY _part_offset ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev FROM t_add
);

DROP TABLE t;
DROP TABLE t_expr;
DROP TABLE t_name;
DROP TABLE t_f;
DROP TABLE t_n;
DROP TABLE t_dep;
DROP TABLE t_b;
DROP TABLE t_i;
DROP TABLE t_p;
DROP TABLE t_v;
DROP TABLE t_r;
DROP TABLE t_r_src;
DROP TABLE t_c;
DROP TABLE t_al;
DROP TABLE t_sub;
DROP TABLE t_sub_dst;
DROP TABLE t_s;
DROP TABLE t_s_dst;
DROP TABLE t_m;
DROP TABLE t_m4;
DROP TABLE t_m_lambda;
DROP TABLE t_m_expr;
DROP TABLE t_m_desc;
DROP TABLE t_m_mixed;
DROP TABLE t_add;
