-- The default implementation for Dynamic arguments (ExecutableFunctionDynamicAdaptor::executeImpl)
-- on a Dynamic column that holds exactly one stored variant plus NULLs: the function is executed on
-- the filtered variant and the result is shaped back to the full row count.
-- Expected behaviour of dynamic_throw_on_type_mismatch is its description in src/Core/Settings.cpp:
-- "true (default) - throw an exception. false - return NULL for those rows instead."
-- bitPositionsToArray returns Array(UInt64) for every integer argument (its FunctionDocumentation in
-- src/Functions/FunctionsBitToArray.cpp). Array(UInt64) cannot be inside Nullable, so the rows that
-- carry no value get the empty array instead of NULL - the same result a plain Nullable argument
-- gives, which the second query of section 3 shows side by side.

SELECT '1. a build error that is not a type mismatch is reported with both settings';
SELECT tupleElement(d, 5) FROM (SELECT if(number % 2, CAST((1, 2), 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4)) SETTINGS dynamic_throw_on_type_mismatch = 0; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT tupleElement(d, 5) FROM (SELECT if(number % 2, CAST((1, 2), 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4)) SETTINGS dynamic_throw_on_type_mismatch = 1; -- { serverError ARGUMENT_OUT_OF_BOUND }
-- The same expression over an empty input returns no rows and no error, so the error above comes
-- from execution of the adaptor, not from query analysis.
SELECT tupleElement(d, 5) FROM (SELECT if(number % 2, CAST((1, 2), 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(0)) SETTINGS dynamic_throw_on_type_mismatch = 0;

SELECT '2. a type mismatch gives NULL for every row with 0 and an error with 1';
SELECT exp2(d) AS r, toTypeName(r) FROM (SELECT if(number % 2, CAST('ab', 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4)) SETTINGS dynamic_throw_on_type_mismatch = 0;
SELECT exp2(d) FROM (SELECT if(number % 2, CAST('ab', 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4)) SETTINGS dynamic_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '3. a nested result that cannot be inside Nullable stays unwrapped';
SELECT bitPositionsToArray(d) AS r, toTypeName(r) FROM (SELECT if(number % 2, CAST(number + 5, 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4));
SELECT bitPositionsToArray(materialize(CAST(NULL, 'Nullable(UInt8)'))) AS r, toTypeName(r);

SELECT '4. a Variant nested result is cast to the Dynamic result type';
SELECT arrayElement(d, 1) AS r, dynamicType(r) FROM (SELECT if(number % 2, CAST(CAST([1, 'a'], 'Array(Variant(String, UInt8))'), 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(4)) SETTINGS allow_suspicious_variant_types = 1;

SELECT '5. a Nullable nested result with a real NULL keeps that row NULL inside Dynamic';
-- arrayElementOrNull returns NULL when the index falls outside the bounds of the array
-- (docs/reference/functions/regular-functions/array-functions.mdx), so the row with the one-element
-- array keeps no value, while the rows with longer arrays keep the third element.
SELECT arrayElementOrNull(d, 3) AS r, dynamicType(r) FROM (SELECT if(number % 2, CAST(range(number), 'Dynamic'), CAST(NULL, 'Dynamic')) AS d FROM numbers(6));
