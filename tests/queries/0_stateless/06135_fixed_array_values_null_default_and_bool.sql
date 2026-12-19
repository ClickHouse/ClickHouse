-- `input_format_null_as_default` replaces only the NULL elements of a `FixedArray`, like for `Array`.
SELECT * FROM format(Values, 'x FixedArray(2, UInt8), y Array(UInt8)', '([NULL,1+1],[NULL,1+1])')
SETTINGS input_format_null_as_default = 1, input_format_values_deduce_templates_of_expressions = 0;

-- `Bool` elements of a `FixedArray` are converted to strings as `true`/`false`, like for `Array`.
SELECT * FROM values('x Array(String), y Array(String)', ([true, false]::FixedArray(2, Bool), [true, false]::Array(Bool)));
SELECT * FROM values('x FixedArray(2, String)', ([true, false]::FixedArray(2, Bool)));
