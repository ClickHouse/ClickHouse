-- https://github.com/ClickHouse/ClickHouse/issues/148619
-- A default of a `Buffer` column that the destination lacks is computed from the columns it reads, whatever the query selects.

SET send_logs_level = 'fatal'; -- the read warns about each missing column

DROP TABLE IF EXISTS buf;
DROP TABLE IF EXISTS dst;

CREATE TABLE dst (k UInt64, a UInt64, arr Array(UInt8), s String, b UInt64, e UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst VALUES (1, 100, [1, 2, 3], '[1,2,3]', 10, 20), (3, 200, [4], '[4]', 30, 40);

CREATE TABLE buf
(
    k UInt64, a UInt64, arr Array(UInt8), s Array(UInt8), b UInt64 DEFAULT a + (5 AS e), e UInt64,
    x UInt64 DEFAULT a + 1,
    y UInt64 DEFAULT x + 10,
    m UInt64 MATERIALIZED a + 2,
    z UInt64 DEFAULT arr.size0 + s.size0,
    l UInt64 DEFAULT length(s),
    r Array(UInt64) DEFAULT range(intDiv(a, 50)),
    v UInt64 DEFAULT k + (2 AS q),
    w UInt64 DEFAULT arraySum(arrayMap(i -> length([1] AS q), [1])) + q,
    u UInt64 DEFAULT b + e,
    `j.e` Tuple(x UInt64) EPHEMERAL, j JSON DEFAULT '{"e" : {"x" : 1}}'
)
ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);

-- Row 2 stays in the buffer and has the same values as row 1 of the destination, so both must read the same.
INSERT INTO buf (k, a, arr, s, b, e) VALUES (2, 100, [1, 2, 3], [1, 2, 3], 10, 20);

-- { echoOn }

SELECT k, x FROM buf ORDER BY k;
SELECT x FROM buf ORDER BY x;
SELECT k, y, m FROM buf ORDER BY k;
SELECT k, x FROM buf PREWHERE a = 100 ORDER BY k;
SELECT k, z FROM buf ORDER BY k;

-- `s` has another type in the destination.
SELECT k, l FROM buf ORDER BY k;
SELECT k, s, l FROM buf ORDER BY k;

SELECT k, r.size0 FROM buf ORDER BY k;
-- The `EPHEMERAL` column `j.e` is not visible on read.
SELECT k, j.e.x FROM buf ORDER BY k;

-- The default of `w` uses an alias that the default of `v` declares too.
SELECT k, v FROM buf ORDER BY k;
SELECT k, v, w FROM buf ORDER BY k;

-- The destination has `b`, so the default of `b` is not used, and `e` is the column, not the alias in that default.
SELECT k, u FROM buf ORDER BY k;
SELECT k, b, e, u FROM buf ORDER BY k;

CREATE ROW POLICY p ON buf USING a = 100 TO ALL;
SELECT k, x FROM buf ORDER BY k;
DROP ROW POLICY p ON buf;

-- { echoOff }

INSERT INTO dst (k, s) VALUES (4, 'not an array');
SELECT k, l FROM buf FORMAT Null; -- { serverError CANNOT_READ_ARRAY_FROM_TEXT }

DROP TABLE buf;
DROP TABLE dst;
