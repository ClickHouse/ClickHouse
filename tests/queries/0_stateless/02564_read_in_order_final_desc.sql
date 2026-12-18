-- Disable force_primary_key_reverse_order: Tests read-in-order optimization sensitive to sort direction
SET force_primary_key_reverse_order = 0;

SET explain_query_plan_default = 'legacy';
SET optimize_read_in_order = 1;
-- Pin the non-lazy FINAL plan: query_plan_optimize_lazy_final rewrites FINAL into
-- multiple read steps (one may be ReadType: Default), which breaks the single
-- ReadType assertion below. Randomization enables it, so force it off.
SET query_plan_optimize_lazy_final = 0;
-- The InReverseOrder assertion below needs the reverse-order FINAL read on; it is randomized in
-- CI, and the last query turns it off explicitly to assert the ReadType: Default fallback.
SET optimize_read_in_reverse_order_final = 1;
DROP TABLE IF EXISTS mytable;

CREATE TABLE mytable
(
    timestamp        UInt64,
    insert_timestamp UInt64,
    key              UInt64,
    value            Float64
) ENGINE = ReplacingMergeTree(insert_timestamp)
    PRIMARY KEY (key, timestamp)
    ORDER BY (key, timestamp);

INSERT INTO mytable (timestamp, insert_timestamp, key, value) VALUES (1900000010000, 1675159000000, 5, 555), (1900000010000, 1675159770000, 5, -1), (1900000020000, 1675159770000, 5, -0.0002), (1900000030000, 1675159770000, 5, 0), (1900000020000, 1675159700000, 5, 555), (1900000040000, 1675159770000, 5, 0.05), (1900000050000, 1675159770000, 5, 1);

SELECT timestamp, value
FROM mytable FINAL
WHERE key = 5
ORDER BY timestamp DESC;

SELECT if(explain like '%ReadType: InOrder%', 'Ok', 'Error: ' || explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT timestamp, value
    FROM mytable FINAL
    WHERE key = 5
    ORDER BY timestamp SETTINGS enable_vertical_final = 0
) WHERE explain like '%ReadType%';


SELECT if(explain like '%ReadType: InReverseOrder%', 'Ok', 'Error: ' || explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT timestamp, value
    FROM mytable FINAL
    WHERE key = 5
    ORDER BY timestamp DESC
) WHERE explain like '%ReadType%';


SELECT if(explain like '%ReadType: Default%', 'Ok', 'Error: ' || explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT timestamp, value
    FROM mytable FINAL
    WHERE key = 5
    ORDER BY timestamp DESC
    SETTINGS optimize_read_in_reverse_order_final = 0
) WHERE explain like '%ReadType%';


DROP TABLE IF EXISTS mytable;
