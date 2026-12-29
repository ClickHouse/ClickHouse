-- the split of a filter step must not move blockSize above the filter, where the block has 1 row
SELECT * FROM (SELECT number + 1 AS k, intDiv(10, blockSize() - 1) AS d FROM numbers(5)) WHERE k = 3 SETTINGS max_threads = 1;
SELECT number + 1 AS k, sum(intDiv(10, blockSize() - 1)) FROM numbers(5) GROUP BY k HAVING k = 3 SETTINGS max_threads = 1;
