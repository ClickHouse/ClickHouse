-- Which types are accepted as the time series identifier of timeSeriesStoreTags(), timeSeriesIdToTags()
-- and timeSeriesIdToGroup(). Expected behaviour per the FunctionDocumentation blocks in
-- src/Functions/TimeSeries/timeSeriesStoreTags.cpp ("Identifier of a time series. Can be of any
-- comparable type. Rows with NULL identifiers are skipped.") and timeSeriesIdToTags.cpp.

SELECT 'accepted: UUID identifier';

SELECT timeSeriesIdToTags(timeSeriesStoreTags(toUUID('00000000-0000-0000-0000-0000000000ff'), [('region', 'eu')], '__name__', 'http_requests'));

SELECT 'accepted: Nullable identifier, the NULL row is skipped';

SELECT timeSeriesStoreTags(CAST(NULL, 'Nullable(UInt64)'), [('region', 'eu')]);
SELECT timeSeriesIdToTags(timeSeriesStoreTags(CAST(7, 'Nullable(UInt64)'), [('region', 'eu')]));

SELECT 'rejected: not a comparable non-Nullable identifier type';

-- A Nullable identifier is accepted only by the function that skips NULL identifiers.
-- timeSeriesIdToTags() does not, and a LowCardinality wrapper keeps the Nullable away from the
-- default implementation for NULLs, so the nullability reaches the identifier check.
SELECT timeSeriesIdToTags(CAST('eu', 'LowCardinality(Nullable(String))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A bare NULL literal is Nullable(Nothing): with the Nullable wrapper removed no identifier type is
-- left, unlike the Nullable(UInt64) identifier above.
SELECT timeSeriesStoreTags(NULL, [('region', 'eu')]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- An aggregate function state is not comparable.
SELECT timeSeriesIdToGroup(quantileState(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Variant and types with dynamic subcolumns are comparable, but an identifier of such a type would
-- not identify one time series, so they are rejected too.
SELECT timeSeriesStoreTags(CAST(1::UInt64, 'Variant(UInt64, String)'), [('region', 'eu')]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesIdToTags(CAST('{}', 'JSON')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
