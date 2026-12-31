-- A query that reads no column the destination of a `Buffer` has still sees all of the destination's rows.

SET send_logs_level = 'error'; -- the read warns about every missing column

DROP TABLE IF EXISTS buf_over_buf;
DROP TABLE IF EXISTS buf;
DROP TABLE IF EXISTS dst;

CREATE TABLE dst (a UInt32) ENGINE = MergeTree ORDER BY a;
INSERT INTO dst SELECT number FROM numbers(5);
CREATE TABLE buf (a UInt32, flag UInt8, five UInt8 DEFAULT 5, six UInt8 MATERIALIZED 6)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);

SELECT 'count()', count() FROM buf;
SELECT 'missing columns', flag, five, six FROM buf;
SELECT 'constant', 1 FROM buf;
SELECT 'where', count() FROM buf WHERE flag = 0;
SELECT 'prewhere', count() FROM buf PREWHERE 1;
SELECT 'group by', five, count() FROM buf GROUP BY five;

CREATE ROW POLICY policy_06564 ON buf USING flag = 0 TO ALL;
SELECT 'row policy, all rows', count() FROM buf;
DROP ROW POLICY policy_06564 ON buf;
CREATE ROW POLICY policy_06564 ON buf USING flag = 1 TO ALL;
SELECT 'row policy, no rows', count() FROM buf;
DROP ROW POLICY policy_06564 ON buf;

INSERT INTO buf (a) VALUES (5);
SELECT 'before the flush', count(), sum(five) FROM buf;
OPTIMIZE TABLE buf;
SELECT 'after the flush', count(), sum(five) FROM buf;

CREATE TABLE buf_over_buf (a UInt32, x UInt8)
    ENGINE = Buffer(currentDatabase(), buf, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT 'Buffer over Buffer', count() FROM buf_over_buf;
SELECT 'Merge over Buffer', count() FROM merge(currentDatabase(), '^buf$');

DROP TABLE buf_over_buf;
DROP TABLE buf;
DROP TABLE dst;

-- The column read for the number of rows is not converted to its type in the `Buffer`.
CREATE TABLE dst (a String) ENGINE = MergeTree ORDER BY a;
INSERT INTO dst VALUES ('abc');
CREATE TABLE buf (a UInt32, y UInt32 DEFAULT 4)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT 'other type', y FROM buf SETTINGS query_plan_enable_optimizations = 1;
SELECT 'other type', y FROM buf SETTINGS query_plan_enable_optimizations = 0;
DROP TABLE buf;
DROP TABLE dst;

CREATE TABLE dst (e String EPHEMERAL, h UInt64 DEFAULT length(e)) ENGINE = MergeTree ORDER BY h;
CREATE TABLE buf (e String)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf VALUES ('abc'), ('de');
OPTIMIZE TABLE buf;
SELECT 'EPHEMERAL', count() FROM buf;
DROP TABLE buf;
DROP TABLE dst;

CREATE TABLE dst (a UInt32) ENGINE = Log;
INSERT INTO dst SELECT number FROM numbers(5);
CREATE TABLE buf (a UInt32, flag UInt8)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT 'Log', count() FROM buf;
DROP TABLE buf;
DROP TABLE dst;
