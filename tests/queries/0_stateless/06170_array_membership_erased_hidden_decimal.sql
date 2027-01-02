-- A NULL `Decimal` tuple field retains a payload that the leaf comparison must not see: scaling the
-- needle to it overflows, yet the pair is decided by nullness alone and does not match.

SET allow_experimental_dynamic_type = 1;

SELECT has(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 10000000000::Int64));
SELECT indexOf(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 10000000000::Int64));
SELECT indexOfAssumeSorted(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 10000000000::Int64));
SELECT countEqual(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 10000000000::Int64));

-- The same NULL field next to a non-NULL one that matches, and a NULL needle field that matches it.
SELECT has(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))')), tuple(1::UInt64::Dynamic, CAST(0.5, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 0.5::Decimal(9, 1)));
SELECT indexOf(materialize([tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))')), tuple(1::UInt64::Dynamic, CAST(0.5, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, 0.5::Decimal(9, 1)));
SELECT indexOf(materialize([tuple(1::UInt64::Dynamic, CAST(0.5, 'Nullable(Decimal(9, 9))')), tuple(1::UInt64::Dynamic, CAST(NULL, 'Nullable(Decimal(9, 9))'))]), tuple(1::UInt8, CAST(NULL, 'Nullable(Int64)')));

-- An outer `Nullable(Tuple(Dynamic, ...))` NULL that retains a `Decimal` underneath.
SELECT has(materialize([CAST(NULL, 'Nullable(Tuple(Dynamic, Decimal(9, 9)))')]), tuple(1::UInt8, 10000000000::Int64));
SELECT countEqual(materialize([CAST(NULL, 'Nullable(Tuple(Dynamic, Decimal(9, 9)))'), CAST((1::UInt64, 0.5), 'Nullable(Tuple(Dynamic, Decimal(9, 9)))')]), tuple(1::UInt8, 0.5::Decimal(9, 1)));
SELECT indexOf(materialize([CAST(NULL, 'Nullable(Tuple(Dynamic, Decimal(9, 9)))'), CAST((1::UInt64, 0.5), 'Nullable(Tuple(Dynamic, Decimal(9, 9)))')]), tuple(1::UInt8, 0.5::Decimal(9, 1)));
