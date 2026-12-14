-- Disable force_primary_key_reverse_order: Tests TTL behavior dependent on ORDER BY
SET force_primary_key_reverse_order = 0;

SELECT 'TTL WHERE';
DROP TABLE IF EXISTS ttl_where;

CREATE TABLE ttl_where
(
    `d` Date,
    `i` UInt32
)
ENGINE = MergeTree
ORDER BY tuple()
TTL d + toIntervalYear(10) DELETE WHERE i % 3 = 0,
    d + toIntervalYear(40) DELETE WHERE i % 3 = 1;

-- The recent rows must be expired by the 10 year TTL, but not by the 40 year TTL, at any current date:
-- they are inserted at 2000-10-10 shifted by the number of years since 2026, and shown shifted back to 2000.

INSERT INTO ttl_where SELECT toDate('2000-10-10') + toIntervalYear(toYear(today()) - 2026), number FROM numbers(10);
INSERT INTO ttl_where SELECT toDate('1970-10-10'), number FROM numbers(10);
OPTIMIZE TABLE ttl_where FINAL;

SELECT if(toYear(d) = 1970, d, d - toIntervalYear(toYear(d) - 2000)) AS d_shown, i FROM ttl_where ORDER BY d_shown, i;

DROP TABLE ttl_where;

SELECT 'TTL GROUP BY';
DROP TABLE IF EXISTS ttl_group_by;

CREATE TABLE ttl_group_by
(
    `d` Date,
    `i` UInt32,
    `v` UInt64
)
ENGINE = MergeTree
ORDER BY (toStartOfMonth(d), i % 10)
TTL d + toIntervalYear(10) GROUP BY toStartOfMonth(d), i % 10 SET d = any(toStartOfMonth(d)), i = any(i % 10), v = sum(v),
    d + toIntervalYear(40) GROUP BY toStartOfMonth(d) SET d = any(toStartOfMonth(d)), v = sum(v);

INSERT INTO ttl_group_by SELECT toDate('2000-10-10') + toIntervalYear(toYear(today()) - 2026), number, number FROM numbers(100);
INSERT INTO ttl_group_by SELECT toDate('1970-10-10'), number, number FROM numbers(100);
OPTIMIZE TABLE ttl_group_by FINAL;

SELECT if(toYear(d) = 1970, d, d - toIntervalYear(toYear(d) - 2000)) AS d_shown, i, v FROM ttl_group_by ORDER BY d_shown, i;

DROP TABLE ttl_group_by;
