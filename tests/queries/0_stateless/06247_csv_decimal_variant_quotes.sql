-- A quoted CSV field of a Variant that has a Decimal alternative is read by
-- tryReadCSVDecimalText (src/IO/readDecimalText.h): the field keeps its quotes,
-- the decimal is parsed, and the closing quote has to match the opening one.
-- Expected behaviour: docs/reference/formats/CSV/CSV.mdx, "When parsing, all
-- values can be parsed either with or without quotes. Both double and single
-- quotes are supported", and input_format_csv_empty_as_default, "Treat empty
-- fields in CSV input as default values".
-- A quoted decimal without an exponent is not read as a Decimal by a Variant
-- that has a Decimal alternative:
-- https://github.com/ClickHouse/ClickHouse/issues/141039 . This test therefore
-- uses exponent forms only, whose correct result is not in doubt, and never
-- asserts a result of that defect.

SET input_format_parallel_parsing = 0;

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
