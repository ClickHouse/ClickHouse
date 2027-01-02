-- Merging a version-1 `uniq` state copies the wide sample of 64-bit hashes of the right-hand state
-- into the left one (`UniquesHashSet::merge`, src/AggregateFunctions/UniquesHashSet.h:982-1000).
-- Two things have to be carried over before the values themselves:
--   * a larger thinning degree of the right-hand sample, which the left one has to adopt and re-thin to,
--     because a sample thinned less is not a sample of the thinned-out set;
--   * the hash zero, which is not kept in the buffer but in a flag of its own (`has_zero`),
--     so copying the buffer alone would lose it, and copying it twice would count it twice.
-- Neither is reachable from inserted data: a thinning degree above the initial 18 appears only above
-- 16384 wide values, i.e. about four billion distinct elements (UniquesHashSet.h:530-541), and the
-- hash zero only for the single element whose full hash equals the wide offset (UniquesHashSet.h:568).
-- Both are reachable from a user-supplied state: the format (UniquesHashSet.h:1081-1088) spells the
-- thinning degree and the values of the wide sample out, and `read` takes any degree up to 48 and
-- turns the value zero back into the flag (UniquesHashSet.h:1220-1251).
--
-- The states below are built from that format: a flags byte (01 - a wide sample follows), the main
-- sample (thinning degree 00, a varint count, the 32-bit hashes), then the wide sample (its thinning
-- degree, a varint count, the 64-bit hashes).

-- With a wide sample far below the 8192 values that its own estimate needs, `uniqMerge` reports the
-- main sample, which is exact while its thinning degree is zero (UniquesHashSet.h:861-884). The four
-- merges below therefore have to report the size of the union of the main samples, 4 in each case,
-- while the wide samples drive the two conditions: w0a and w0b carry the hash zero, wnz does not,
-- and w20 is thinned at degree 20 against the 18 of the others.
-- Columns: [w0a, w0b], [wnz, w0a], [w20, w0a], [w0a, w20].
WITH
  CAST(unhex('010003' || '01000000' || '02000000' || '03000000' || '12' || '01' || '0000000000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w0a,
  CAST(unhex('010002' || '03000000' || '04000000' || '12' || '01' || '0000000000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w0b,
  CAST(unhex('010001' || '05000000' || '12' || '01' || '0000040000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS wnz,
  CAST(unhex('010001' || '06000000' || '14' || '01' || '0000100000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w20
SELECT
  arrayReduce('uniqMerge', [w0a, w0b]),
  arrayReduce('uniqMerge', [wnz, w0a]),
  arrayReduce('uniqMerge', [w20, w0a]),
  arrayReduce('uniqMerge', [w0a, w20]);

-- The same two conditions with a wide sample of 8192 values, which is what `uniqMerge` reports from
-- once it is reached, so that the result follows the sample: it is the number of its values times two
-- to the power of its thinning degree, plus a pseudo-random remainder that hides the rounding
-- (UniquesHashSet.h:861-881). The 8192 values are multiples of 2^48, so no thinning degree used here
-- drops any of them and only the two conditions move the result.
-- Columns, and what each has to report:
--   1  [big]            8192 values at degree 18: 8192 * 2^18 = 2147483648, plus the remainder.
--   2  [big, w0a]       the hash zero of w0a is added to a sample that has none: 8193 * 2^18.
--   3  [big, w0a, w0b]  the hash zero of w0b is already there and is not counted again: 8193 * 2^18.
--   4  [w0a, big]       the same union built in the other order, where the hash zero arrives first
--                       and is what creates the wide sample of the result: 8193 * 2^18.
--   5  [big, w20]       the degree 20 of w20 is adopted, so the same values stand for four times
--                       as many elements, and its own value is added: 8193 * 2^20.
--   6  [w20, big]       the same union in the other order: 8193 * 2^20.
--   7  [big, w0a, w20]  degree 20 and the hash zero together: 8194 * 2^20.
WITH
  '010003' || '01000000' || '02000000' || '03000000' || '12' || '8040' ||
    arrayStringConcat(arrayMap(i -> hex(reinterpretAsFixedString(bitShiftLeft(toUInt64(i), 48))),
                               range(1, 8193))) AS big_hex,
  CAST(unhex(big_hex), 'AggregateFunction(1, uniq, UInt64)') AS big,
  CAST(unhex('010003' || '01000000' || '02000000' || '03000000' || '12' || '01' || '0000000000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w0a,
  CAST(unhex('010002' || '03000000' || '04000000' || '12' || '01' || '0000000000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w0b,
  CAST(unhex('010001' || '06000000' || '14' || '01' || '0000100000000000'),
       'AggregateFunction(1, uniq, UInt64)') AS w20
SELECT
  arrayReduce('uniqMerge', [big]),
  arrayReduce('uniqMerge', [big, w0a]),
  arrayReduce('uniqMerge', [big, w0a, w0b]),
  arrayReduce('uniqMerge', [w0a, big]),
  arrayReduce('uniqMerge', [big, w20]),
  arrayReduce('uniqMerge', [w20, big]),
  arrayReduce('uniqMerge', [big, w0a, w20]);
