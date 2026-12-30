-- A value of a JSON type with the source holds an object, so malformed data with nested values of this type is rejected
-- before it's decoded: the key of a `mergedJSONPatch` state is decoded without a complexity limit.
SELECT CAST(concat(unhex('01016100'), repeat(char(25), 50000), unhex('140000')), 'AggregateFunction(mergedJSONPatch, JSON, UUID)'); -- { serverError INCORRECT_DATA }
SELECT CAST(concat(unhex('01016100'), char(25), unhex('0400')), 'AggregateFunction(mergedJSONPatch, JSON, UUID)'); -- { serverError INCORRECT_DATA }
