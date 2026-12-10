-- Few distinct keys repeated over more input than a small set holds still fill a small set once the streams drop the
-- repeats, instead of a table of regions, which takes its smallest size for every region. So both sets fit
-- `max_bytes_in_set`: two sparse numbers, and a thousand keys of 32 bytes.

SET enable_adaptive_set = 1, max_threads = 1;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;

SELECT count() FROM numbers(3) WHERE number IN (SELECT if(number % 2 = 0, toUInt64(0), toUInt64(1099511627776)) FROM numbers(200000))
SETTINGS max_bytes_in_set = 1048576;
SELECT count() FROM numbers(1000) WHERE bitShiftLeft(toUInt256(number), 192) IN (SELECT bitShiftLeft(toUInt256(number % 1000), 192) FROM numbers(200000))
SETTINGS max_bytes_in_set = 1048576;
