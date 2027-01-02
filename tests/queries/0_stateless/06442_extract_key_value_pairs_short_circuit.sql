SET short_circuit_function_evaluation = 'enable', extract_key_value_pairs_max_pairs_per_row = 2;

-- Only the skipped row exceeds the pair limit.
SELECT if(keep, extractKeyValuePairs(s), map())
FROM values('keep UInt8, s String', (1, 'a:1,b:2'), (0, 'a:1,b:2,c:3')) ORDER BY keep DESC;

SELECT multiIf(keep, mapFromString(s), map())
FROM values('keep UInt8, s String', (1, 'a:1'), (0, 'a:1,b:2,c:3')) ORDER BY keep DESC;

SELECT keep AND mapContains(extractKeyValuePairsWithEscaping(s), 'a')
FROM values('keep UInt8, s String', (1, 'a:1'), (0, 'a:1,b:2,c:3')) ORDER BY keep DESC;

-- A selected row must still respect the limit.
SELECT if(keep, extractKeyValuePairs(s), map())
FROM values('keep UInt8, s String', (0, 'a:1'), (1, 'a:1,b:2,c:3')); -- { serverError LIMIT_EXCEEDED }
