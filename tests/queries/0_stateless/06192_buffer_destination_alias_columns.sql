-- A column stored in a `Buffer` table can be an `ALIAS` in the destination table.
CREATE TABLE dst (a Int32, b Int32 ALIAS a + 1) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf (a Int32, b Int32) ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst VALUES (1);
INSERT INTO buf VALUES (10, 100);
SELECT a, b FROM buf ORDER BY a;
SELECT b FROM buf ORDER BY b;
SELECT a FROM buf WHERE b = 2;

-- Another type in the `Buffer` table.
CREATE TABLE dst_type (a Int32, b Int32 ALIAS a + 1) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf_type (a Int32, b Int64) ENGINE = Buffer(currentDatabase(), dst_type, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_type VALUES (1);
SELECT a, b, toTypeName(b) FROM buf_type;

-- An `ALIAS` over another `ALIAS` and over a column the `Buffer` table does not have.
CREATE TABLE dst_chain (a Int32, c Int32, b Int32 ALIAS c * 10, d Int32 ALIAS b + a) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf_chain (a Int32, b Int32, d Int32) ENGINE = Buffer(currentDatabase(), dst_chain, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_chain VALUES (1, 5);
SELECT a, b, d FROM buf_chain;
SELECT d FROM buf_chain;

-- An `ALIAS` without inputs.
CREATE TABLE dst_const (s String, k UInt8 ALIAS 7) ENGINE = MergeTree ORDER BY s;
CREATE TABLE buf_const (s String, k UInt8) ENGINE = Buffer(currentDatabase(), dst_const, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_const VALUES ('x');
INSERT INTO buf_const VALUES ('y', 1);
SELECT s, k FROM buf_const ORDER BY s;
SELECT k FROM buf_const ORDER BY k;
SELECT count() FROM buf_const SETTINGS optimize_trivial_count_query = 0;

-- An `ALIAS` over a virtual column.
CREATE TABLE dst_virtual (a Int32, v String ALIAS concat(_table, ':', toString(a))) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf_virtual (a Int32, v String) ENGINE = Buffer(currentDatabase(), dst_virtual, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_virtual VALUES (1);
SELECT a, v FROM buf_virtual;

-- Subcolumns of an `ALIAS`.
CREATE TABLE dst_sub (a Int32, n Nullable(Int32) ALIAS if(a > 1, a, NULL), arr Array(Int32) ALIAS arrayResize([a], a)) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf_sub (a Int32, n Nullable(Int32), arr Array(Int32)) ENGINE = Buffer(currentDatabase(), dst_sub, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_sub VALUES (1), (3);
SELECT a, n, arr FROM buf_sub ORDER BY a;
SELECT a, n.null, arr.size0 FROM buf_sub ORDER BY a;
SELECT a, isNull(n), length(arr) FROM buf_sub ORDER BY a SETTINGS optimize_functions_to_subcolumns = 1;

-- An `ALIAS` over a subcolumn of another `ALIAS`.
CREATE TABLE dst_nested (x UInt64, t Tuple(v UInt64) ALIAS tuple(x * 2), w UInt64 ALIAS t.v + 1) ENGINE = MergeTree ORDER BY x;
CREATE TABLE buf_nested (x UInt64, t Tuple(v UInt64), w UInt64) ENGINE = Buffer(currentDatabase(), dst_nested, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_nested VALUES (3);
SELECT x, t, w FROM buf_nested;
SELECT w, t.v FROM buf_nested;

-- A `Buffer` column named like a subcolumn of an `ALIAS` of the destination table.
CREATE TABLE dst_dotted (a Int32, n Nullable(Int32) ALIAS if(a > 1, a, NULL)) ENGINE = MergeTree ORDER BY a;
CREATE TABLE buf_dotted (a Int32, `n.null` UInt8) ENGINE = Buffer(currentDatabase(), dst_dotted, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_dotted VALUES (1), (3);
SELECT a, `n.null` FROM buf_dotted ORDER BY a;
SELECT `n.null` FROM buf_dotted ORDER BY `n.null`;

-- A destination table that cannot read subcolumns.
CREATE TABLE dst_stripe (arr Array(Int32), b UInt64 ALIAS arr.size0) ENGINE = StripeLog;
CREATE TABLE buf_stripe (arr Array(Int32), b UInt64) ENGINE = Buffer(currentDatabase(), dst_stripe, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_stripe VALUES ([1, 2]);
SELECT arr, b FROM buf_stripe;
SELECT b FROM buf_stripe;

-- A filter forwarded into the destination read, over columns the query does not select.
INSERT INTO dst VALUES (2);
SELECT b FROM buf PREWHERE a = 2;
SELECT k FROM buf_const PREWHERE s = 'x';
CREATE ROW POLICY rp_06192 ON buf FOR SELECT USING a = 2 TO CURRENT_USER;
SELECT b FROM buf;
DROP ROW POLICY rp_06192 ON buf;
CREATE TABLE dst_flag (f UInt8, b Int32 ALIAS f + 1) ENGINE = MergeTree ORDER BY f;
CREATE TABLE buf_flag (f UInt8, b Int32) ENGINE = Buffer(currentDatabase(), dst_flag, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO dst_flag VALUES (0), (1);
SELECT b FROM buf_flag PREWHERE f;
