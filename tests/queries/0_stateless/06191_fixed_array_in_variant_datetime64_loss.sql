-- A `FixedArray` inside a `Variant` probe of `IN` is checked for the timestamps that the conversion to the key type changes,
-- as an `Array` is: the truncated value is not a member.

SET allow_experimental_fixed_array_type = 1;

WITH CAST([toDateTime64('2026-01-01 00:00:00.001', 3)]::FixedArray(1, DateTime64(3)), 'Variant(FixedArray(1, DateTime64(3)), String)') AS v
SELECT
    (0, v) = (0, [toDateTime('2026-01-01 00:00:00')]),
    (0, v) IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')]::FixedArray(1, DateTime))),
    (0, v) NOT IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')]::FixedArray(1, DateTime))),
    (0, v) IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')])),
    (0, v) IN (SELECT (0, [toDateTime64('2026-01-01 00:00:00.001', 3)]::FixedArray(1, DateTime64(3))));

-- The same timestamp without a fraction is a member.
WITH CAST([toDateTime64('2026-01-01 00:00:00', 3)]::FixedArray(1, DateTime64(3)), 'Variant(FixedArray(1, DateTime64(3)), String)') AS v
SELECT
    (0, v) IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')]::FixedArray(1, DateTime))),
    (0, v) IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')]));

-- An `Array` inside a `Variant` probe, for comparison.
WITH CAST([toDateTime64('2026-01-01 00:00:00.001', 3)], 'Variant(Array(DateTime64(3)), String)') AS v
SELECT (0, v) IN (SELECT (0, [toDateTime('2026-01-01 00:00:00')]::FixedArray(1, DateTime)));

-- A `FixedArray` probe outside of a `Variant`.
SELECT [toDateTime64('2026-01-01 00:00:00.001', 3)]::FixedArray(1, DateTime64(3)) IN (SELECT [toDateTime('2026-01-01 00:00:00')]);
