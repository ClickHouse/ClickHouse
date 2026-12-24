-- `limit + offset` does not fit in `UInt64`: every row is skipped by the offset, so `WITH TIES` must not evaluate the sum.
SELECT count() FROM (SELECT number FROM numbers(80) ORDER BY number LIMIT 18446744073709551614, 0.1 WITH TIES);
SELECT count() FROM (SELECT number FROM numbers(80) ORDER BY number OFFSET 18446744073709551615 ROWS FETCH FIRST 0.5 ROWS WITH TIES) SETTINGS max_block_size = 3;
