-- A `FixedArray` is rebuilt from a converted `Field`, where a `Date` converted to `DateTime` is a signed integer.
SELECT * FROM values('x FixedArray(1, DateTime(\'UTC\'))', ([toDate('1970-01-02')]));
SELECT * FROM values('x Tuple(FixedArray(1, DateTime(\'UTC\')))', (tuple([toDate('1970-01-02')])));
SELECT * FROM values('x Map(String, FixedArray(1, DateTime(\'UTC\')))', (map('a', [toDate('1970-01-02')])));

-- The expression fallback of `INSERT VALUES`.
SET allow_experimental_fixed_array_type = 1;
DROP TABLE IF EXISTS fixed_array_datetime;
CREATE TABLE fixed_array_datetime (x FixedArray(1, DateTime('UTC'))) ENGINE = Memory;
SET input_format_values_deduce_templates_of_expressions = 0;
INSERT INTO fixed_array_datetime VALUES ([toDate('1970-01-02')]);
SELECT * FROM fixed_array_datetime;
DROP TABLE fixed_array_datetime;

-- A literal set of `IN` converts the elements like for `Array`: without the source element type, as a raw number,
-- see https://github.com/ClickHouse/ClickHouse/issues/145833.
SELECT ([toDateTime('1970-01-02 00:00:00', 'UTC')]::FixedArray(1, DateTime('UTC')) IN ([toDate('1970-01-02')]))
    = ([toDateTime('1970-01-02 00:00:00', 'UTC')] IN ([toDate('1970-01-02')]));

-- A field of another size is still refused.
SELECT * FROM values('x FixedArray(2, DateTime(\'UTC\'))', ([toDate('1970-01-02')])); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH, BAD_ARGUMENTS, TYPE_MISMATCH }
