-- A hash join on a single `String` key packs its keys (see `enable_packed_string_keys_in_hash_join`), and builds the
-- keys of a left block 256 rows at a time in `PackedStringJoinKey::buildRange`. A key of 15 bytes or more is hashed, a
-- shorter one is stored inline. With a `Nullable` left key the join also passes the skip bytes of the block, one per row
-- and set for every row whose key is `NULL`. A chunk that has a long key and a skipped row then has to give the skipped
-- rows a length of zero so that they are not hashed, and when every unskipped row of such a chunk is long it builds no
-- inline key at all. 05457, 05460, 05461, 05463 and 05814 cover the packed keys of a `String` key without `NULL`s.
--
-- `NULL` is equal to nothing, not even to another `NULL`, so a left row with a `NULL` key is never joined, and with
-- `join_use_nulls = 0` the right columns of a left row without a match get the default value: see
-- docs/reference/statements/select/join.mdx, "NULL and NaN values in JOIN keys" and "Processing of empty or NULL cells".
-- No payload of the right table is 0, so `v = 0` says exactly that a left row found no match. A `LEFT` join
-- on a key that is unique on the right must therefore return every left row once, whatever the keys look like, and the
-- same query with exact keys is the cross-check.
--
-- 300 left rows give one chunk of 256 rows and one of 44, and both chunks hold `NULL` keys. A minimum of 0 packs the
-- keys on any host, also for a hash table that fits into the L2 cache.

SET enable_parallel_replicas = 0;
SET enable_packed_string_keys_in_hash_join = 1;
SET min_rows_for_packed_string_keys_in_hash_join = 0;
SET join_algorithm = 'hash';
SET join_use_nulls = 0;
SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 0;
SET collect_hash_table_stats_during_joins = 0;
SET max_bytes_before_external_join = 0;
SET max_bytes_ratio_before_external_join = 0;
SET max_block_size = 65409;
SET max_joined_block_size_rows = 65409;

-- Key number `n` is `n` padded to 24 bytes with `-`, which is long, or to 8 bytes with `+`, which is short. The right
-- side holds both forms of the keys 0 to 29, and the left sides use the keys 0 to 39, so 10 of them never match.
CREATE TABLE rk (k String, v UInt64) ENGINE = Memory;
INSERT INTO rk SELECT leftPad(toString(number), 24, '-'), number + 1 FROM numbers(30);
INSERT INTO rk SELECT leftPad(toString(number), 8, '+'), number + 101 FROM numbers(30);

-- Every key that is not `NULL` is long, so each chunk takes the path without inline keys.
CREATE TABLE l_long (i UInt64, k Nullable(String)) ENGINE = Memory;
INSERT INTO l_long SELECT number, if(number % 5 = 0, NULL, leftPad(toString(number % 40), 24, '-')) FROM numbers(300);

-- Short and long keys mixed, so each chunk builds an inline key for every row and overwrites the long ones.
CREATE TABLE l_mixed (i UInt64, k Nullable(String)) ENGINE = Memory;
INSERT INTO l_mixed SELECT number,
    multiIf(number % 5 = 0, NULL, number % 2 = 0, leftPad(toString(number % 40), 8, '+'), leftPad(toString(number % 40), 24, '-'))
FROM numbers(300);

SELECT 'l_long', getSetting('enable_packed_string_keys_in_hash_join'),
    count(), countIf(l_long.k IS NULL AND v = 0), countIf(l_long.k IS NOT NULL AND v = 0), sum(v)
FROM l_long LEFT JOIN rk ON l_long.k = rk.k
SETTINGS enable_packed_string_keys_in_hash_join = 1;
SELECT 'l_long', getSetting('enable_packed_string_keys_in_hash_join'),
    count(), countIf(l_long.k IS NULL AND v = 0), countIf(l_long.k IS NOT NULL AND v = 0), sum(v)
FROM l_long LEFT JOIN rk ON l_long.k = rk.k
SETTINGS enable_packed_string_keys_in_hash_join = 0;

SELECT 'l_mixed', getSetting('enable_packed_string_keys_in_hash_join'),
    count(), countIf(l_mixed.k IS NULL AND v = 0), countIf(l_mixed.k IS NOT NULL AND v = 0), sum(v)
FROM l_mixed LEFT JOIN rk ON l_mixed.k = rk.k
SETTINGS enable_packed_string_keys_in_hash_join = 1;
SELECT 'l_mixed', getSetting('enable_packed_string_keys_in_hash_join'),
    count(), countIf(l_mixed.k IS NULL AND v = 0), countIf(l_mixed.k IS NOT NULL AND v = 0), sum(v)
FROM l_mixed LEFT JOIN rk ON l_mixed.k = rk.k
SETTINGS enable_packed_string_keys_in_hash_join = 0;

DROP TABLE l_long;
DROP TABLE l_mixed;
DROP TABLE rk;
