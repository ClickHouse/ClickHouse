SET allow_introspection_functions = 1;

-- A tracked allocation and an untracked one share the same trace.
CREATE TABLE t ENGINE = Memory AS
SELECT flameGraphState(['root', 'leaf'], size, ptr) AS s
FROM values('size Int64, ptr UInt64', (100, 1), (1000, 0));

SELECT finalizeAggregation(s) FROM t;
SELECT finalizeAggregation(s) FROM t;

-- Only the tracked allocation can be freed by another state.
INSERT INTO t SELECT flameGraphState(['free'], toInt64(-100), toUInt64(1));
SELECT flameGraphMerge(s) FROM t;
SELECT flameGraphMerge(s) FROM t;

-- Merging with the free must leave the original allocation intact.
SELECT arrayJoin(finalizeAggregation(s)) FROM t;

DROP TABLE t;

-- Untracked samples can also end at the root or at an internal node.
SELECT arraySort(flameGraphMerge(s))
FROM
(
    SELECT flameGraphState(trace) AS s
    FROM values('trace Array(String)', ([]), (['root']), (['root', 'leaf']))
);

-- The untracked total can exceed the range of a single `Int64` sample.
SELECT flameGraphMerge(s)
FROM
(
    SELECT flameGraphState(['large'], size) AS s
    FROM values('size Int64', (9223372036854775807), (1))
);
