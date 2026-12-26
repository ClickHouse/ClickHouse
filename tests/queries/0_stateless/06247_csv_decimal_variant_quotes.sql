-- Regression for #141039. Quoting must not change which Variant alternative wins.
SET input_format_parallel_parsing = 0;

SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25"$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal32(2), String)', $$1.25
"1.25"
'1.25'
"1.25e0"
"0"
"-1.259"
"bad"
"1.2.3"
"."
"-"
"1.25x"
1.25x
"1.25e0x"
$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal64(4), String)', $$"0.0123"$$);

-- Other alternatives still accept their own quoted values.
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"192.0.2.1"$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(UInt32, String)', $$"7"$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Float64, String)', $$"1.25"$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Date, String)', $$"2024-01-02"$$);

SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25x"$$); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25'$$); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25$$); -- { serverError INCORRECT_DATA }

-- Quotes that match: the value is read, and the Decimal alternative wins.
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$'1.25e1'$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25e1"$$);
SELECT v, variantType(v) FROM format(CSV, 'v Variant(Decimal64(3), IPv4)', $$'-2.5e2'$$);

-- A closing quote of the other kind, and no closing quote at all: the field is
-- no decimal, and no alternative of the Variant parses it either.
SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$'1.25e1"$$); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$'1.25e1$$); -- { serverError INCORRECT_DATA }
SELECT v FROM format(CSV, 'v Variant(Decimal32(2), IPv4)', $$"1.25e1$$); -- { serverError INCORRECT_DATA }

-- An empty field is the default value of the Variant, NULL, while
-- input_format_csv_empty_as_default is on; with it off there is nothing to read.
SELECT isNull(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4), w UInt8', $$,7$$) SETTINGS input_format_csv_empty_as_default = 1;
SELECT isNull(v) FROM format(CSV, 'v Variant(Decimal32(2), IPv4), w UInt8', $$,7$$) SETTINGS input_format_csv_empty_as_default = 0; -- { serverError INCORRECT_DATA }
