-- A scalar subquery in a TTL condition keeps a `Time` or `Date32` value that is past the range of its type.

DROP TABLE IF EXISTS ttl_scalar;

CREATE TABLE ttl_scalar (d DateTime, seconds Int32, days Int32) ENGINE = MergeTree ORDER BY (seconds, days)
TTL d + INTERVAL 1 DAY DELETE WHERE seconds = toInt32((SELECT toTime('999:59:59') + 1)) OR days = toInt32((SELECT toDate32('9999-12-31') + 1));

INSERT INTO ttl_scalar VALUES ('2020-01-01 00:00:00', 3599999, 0), ('2020-01-01 00:00:00', 3600000, 0), ('2020-01-01 00:00:00', 0, 2932896), ('2020-01-01 00:00:00', 0, 2932897);
OPTIMIZE TABLE ttl_scalar FINAL;

-- The rows with 3600000 and 2932897 are deleted.
SELECT seconds, days FROM ttl_scalar ORDER BY ALL;

DROP TABLE ttl_scalar;
