SET allow_introspection_functions = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS flamegraph_states;
CREATE TABLE flamegraph_states (k UInt64, s AggregateFunction(flameGraph, Array(String), Int64, UInt64)) ENGINE = Memory;

-- Two tracked allocations and an untracked one share the same leaf.
INSERT INTO flamegraph_states
SELECT number, flameGraphState(['root', toString(number)], amount, ptr)
FROM numbers(2)
ARRAY JOIN [toInt64(40), 60, 1000] AS amount, [toUInt64(1), 2, 0] AS ptr
GROUP BY number;

SELECT finalizeAggregation(s) FROM flamegraph_states WHERE k = 0;
SELECT finalizeAggregation(s) FROM flamegraph_states WHERE k = 0;
SELECT finalizeAggregation(s) FROM flamegraph_states WHERE k = 0;

DROP TABLE flamegraph_states;
