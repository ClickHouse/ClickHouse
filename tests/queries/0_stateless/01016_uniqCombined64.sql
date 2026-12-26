-- for small cardinality the 64 bit hash perform worse, but for 1e10:
-- 4 byte hash: 2.8832809652e10
-- 8 byte hash: 0.9998568925e10
-- (the 4 byte hash number is from before the improved HyperLogLog estimator of `HyperLogLogCounter`)
-- but hence checking with 1e10 values takes too much time (~45 secs), this
-- test is just to ensure that both functions work on a smaller cardinality. At 1e7 their results
-- are now equal, which is fine.

SELECT uniqCombined(number)   FROM numbers(1e7);
SELECT uniqCombined64(number) FROM numbers(1e7);
