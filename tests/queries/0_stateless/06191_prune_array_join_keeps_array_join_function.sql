-- an arrayJoin function in an ARRAY JOIN expression multiplies rows, so the pass must keep it

SELECT n.a FROM numbers(1) ARRAY JOIN nested(['a', 'b'], [number], arrayJoin([[10], [20]])) AS n;
SELECT tupleElement(n, 'a') FROM numbers(1) ARRAY JOIN nested(['a', 'b'], [number], arrayJoin([[10], [20]])) AS n;
SELECT x FROM numbers(1) ARRAY JOIN [1] AS x, arrayJoin([[10], [20]]) AS y;
SELECT x FROM (SELECT x FROM numbers(1) ARRAY JOIN [1] AS x, arrayJoin([[10], [20]]) AS y);

-- the kept expression reads an element of an earlier ARRAY JOIN
SELECT number FROM numbers(1) ARRAY JOIN nested(['a', 'b'], [number], [number + 1]) AS n ARRAY JOIN [0] AS x, [arrayJoin([tupleElement(n, 'b')])] AS y;
SELECT number FROM numbers(1) ARRAY JOIN nested(['a', 'b'], [number], [number + 1]) AS n ARRAY JOIN [0] AS x, [arrayJoin([tupleElement(n, 'b'), tupleElement(n, 'b')])] AS y;
