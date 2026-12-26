-- `sumKahan` keeps several partial sums and merges them. The rounding error of each partial sum must be corrected, not doubled.

SELECT 'merge of the partial sums of one block';
SELECT sumKahan(number / 10) FROM numbers(8);
SELECT sumKahan(x) FROM (SELECT arrayJoin([1e16, -1e16, 0., 0., 1., 0., 0., 0.]) AS x);
SELECT sumKahan(x) FROM (SELECT arrayJoin([1e16, -1e16, NULL, 0., 1., 0., 0., 0.]) AS x);
SELECT sumKahanIf(x, 1) FROM (SELECT arrayJoin([1e16, -1e16, 0., 0., 1., 0., 0., 0.]) AS x);

SELECT 'a row added after the partial sums were merged';
SELECT sumKahan(x) FROM (SELECT arrayJoin([1e16, 1., 0., 0., 1.]) AS x);

SELECT 'merge of states, in both orders';
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [1e16, 1.]), arrayReduce('sumKahanState', [-1e16])]) AS s);
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([arrayReduce('sumKahanState', [-1e16]), arrayReduce('sumKahanState', [1e16, 1.])]) AS s);

SELECT 'a stored state: sum 1e16, compensation 1, as older versions write it after a merge';
SELECT sumKahanMerge(s) FROM (SELECT arrayJoin([CAST(unhex('0080E03779C34143000000000000F03F') AS AggregateFunction(sumKahan, Float64)), arrayReduce('sumKahanState', [-1e16])]) AS s);

SELECT 'the same state is written for rows that were only added';
SELECT hex(arrayReduce('sumKahanState', [1e16, 1.]));
