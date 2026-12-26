SET optimize_and_compare_chain = 1;
SET optimize_redundant_comparisons = 1;

-- Both dates promote to the same timestamp, but only the skipped day satisfies the date bound.
SELECT d FROM values('d Date', ('2011-12-30'), ('2011-12-31'))
WHERE d = toDateTime('2011-12-31 00:00:00', 'Pacific/Apia') AND d < toDate('2011-12-31');

SELECT d FROM values('d Date', ('2011-12-30'), ('2011-12-31'))
WHERE d = toDateTime64('2011-12-31 00:00:00', 3, 'Pacific/Apia') AND d < toDate('2011-12-31');

SELECT d FROM values('d Date32', ('2011-12-30'), ('2011-12-31'))
WHERE d = toDateTime64('2011-12-31 00:00:00', 3, 'Pacific/Apia') AND d < toDate32('2011-12-31');

-- An ordinary midnight still identifies one date.
SELECT count() FROM values('d Date', ('2011-12-30'), ('2011-12-31'))
WHERE d = toDateTime('2011-12-31 00:00:00', 'UTC') AND d < toDate('2011-12-31');
