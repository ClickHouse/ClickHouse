-- Tags: no-tsan
-- A key with 1100 dotted components is an object 1100 levels deep: the String input cannot parse it and the JSON
-- input writes it, except under TSan, where `checkStackSize` allows only 5% of the thread stack (TOO_DEEP_RECURSION).

DROP TABLE IF EXISTS t_deep;
CREATE TABLE t_deep (j JSON) ENGINE = Memory;
INSERT INTO t_deep SELECT ('{"' || arrayStringConcat(arrayMap(x -> 'k', range(1100)), '.') || '":1,"o":2}')::JSON;
SELECT length(JSON_QUERY(j, '$')) > 1100, JSON_QUERY(j::String, '$') FROM t_deep;
DROP TABLE t_deep;
