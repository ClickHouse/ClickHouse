-- Reading a `Buffer` whose destination has other columns logs a warning per read.
SET send_logs_level = 'error';

CREATE TABLE dst (k UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst VALUES (1, [1, 2]), (2, []), (3, [5]);
CREATE TABLE buf (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), `n.t` Array(Tuple(x UInt8, y String)), `m.z` Array(UInt8))
ENGINE = Buffer(currentDatabase(), dst, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
-- This row stays in the buffer.
INSERT INTO buf VALUES (4, [6, 7, 8], [1, NULL, 3], [(1, 'a'), (2, 'b'), (3, 'c')], [9]);

SELECT '-- the member, no array of its Nested is requested';
SELECT k, n.b, m.z FROM buf ORDER BY k;
SELECT n.b FROM buf ORDER BY length(n.b);
SELECT k, count() FROM buf ARRAY JOIN n.b GROUP BY k ORDER BY k;

SELECT '-- its subcolumns';
SELECT k, length(n.b), n.b.null, n.t.x FROM buf ORDER BY k;
SELECT k, n.a, length(n.b) FROM buf ORDER BY k;

SELECT '-- a filter reads the other array';
SELECT k, n.b FROM buf PREWHERE has(n.a, 5);
CREATE ROW POLICY p ON buf USING has(n.a, 5) TO ALL;
SELECT k, n.b FROM buf;
DROP ROW POLICY p ON buf;

SELECT '-- a row policy on the member';
CREATE ROW POLICY p ON buf USING length(n.b) = 2 TO ALL;
SELECT k FROM buf;
DROP ROW POLICY p ON buf;

SELECT '-- the default of `s` cannot be calculated over the type that `n.a` has in the destination';
CREATE TABLE dst_s (k UInt8, `n.a` Array(String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_s VALUES (1, ['1', '2']);
CREATE TABLE buf_s (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), s UInt64 DEFAULT arraySum(n.a))
ENGINE = Buffer(currentDatabase(), dst_s, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, n.b FROM buf_s;
SELECT k, n.b FROM buf_s PREWHERE has(n.a, 2);

SELECT '-- share_nested_offsets = 0';
CREATE TABLE dst_0 (k UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
INSERT INTO dst_0 VALUES (1, [1, 2]);
CREATE TABLE buf_0 (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)))
ENGINE = Buffer(currentDatabase(), dst_0, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, n.a, n.b FROM buf_0;
SELECT k, length(n.b) FROM buf_0;

SELECT '-- an array with a default has other sizes in an old part';
CREATE TABLE dst_d (k UInt8, `n.c` Array(String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_d VALUES (1, ['x', 'y']);
ALTER TABLE dst_d ADD COLUMN `n.a` Array(UInt8) DEFAULT [7];
CREATE TABLE buf_d (k UInt8, `n.a` Array(UInt8), `n.b` Array(Nullable(UInt8)), `n.c` Array(String))
ENGINE = Buffer(currentDatabase(), dst_d, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, n.b FROM buf_d;
SELECT k, n.a, n.b FROM buf_d;
SELECT k, n.c, n.b FROM buf_d PREWHERE has(n.a, 7);

SELECT '-- a Memory destination';
CREATE TABLE dst_m (k UInt8, `n.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO dst_m VALUES (1, [1, 2]);
CREATE TABLE buf_m (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8))
ENGINE = Buffer(currentDatabase(), dst_m, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, n.b FROM buf_m;

DROP TABLE buf, buf_s, buf_0, buf_d, buf_m, dst, dst_s, dst_0, dst_d, dst_m;
