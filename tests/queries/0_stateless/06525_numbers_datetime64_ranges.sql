SELECT count() FROM numbers(10) WHERE number > toDateTime64(5, 3);
SELECT count() FROM numbers_mt(10) WHERE number >= 5 AND number > toDateTime64(5, 3);
SELECT count() FROM numbers(10) WHERE number <= toDateTime64(5, 3);
SELECT count() FROM numbers(10) WHERE number < toDateTime64(5, 3);

-- No integer matches a fractional point. Both adjacent integers must survive its complement.
SELECT count() FROM numbers(10) WHERE number = toDateTime64(5.5, 3);
SELECT count() FROM numbers(10) WHERE number != toDateTime64(5.5, 3);
SELECT arraySort(groupArray(number)) FROM numbers(3) WHERE number != fromUnixTimestamp64Milli(toInt64(1), 'UTC');
SELECT count() FROM numbers(10) WHERE number >= toDateTime64(5.5, 3);
SELECT count() FROM numbers(10) WHERE number < toDateTime64(5.5, 3);
SELECT count() FROM numbers(10) WHERE number > toDateTime64(-0.5, 3);

SELECT arraySort(groupArray(generate_series)) FROM generate_series(1, 11, 2)
WHERE generate_series > toDateTime64(3, 3) AND generate_series < toDateTime64(9.5, 3);
SELECT arraySort(groupArray(prime)) FROM system.primes
WHERE prime > toDateTime64(2, 3) AND prime <= toDateTime64(7.5, 3);
