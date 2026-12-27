-- Guards on the `needles` argument in initializeSearchTokens() of hasAnyTokens() and hasAllTokens().
--
-- Both functions are variadic, so the number, the constness and the type of their arguments are
-- checked in getReturnTypeImpl() only. A NULL constant argument makes the overload resolver return
-- Nullable(Nothing) and skip that check (IFunctionOverloadResolver::getReturnTypeWithoutLowCardinality),
-- while the function itself is still built. The guards must then produce an empty set of search
-- tokens instead of reading an argument that is not there.
--
-- Expected behaviour. A function returns NULL when one of its arguments is a NULL constant
-- (useDefaultImplementationForNulls, the same shape as `SELECT splitByChar(NULL)` or
-- `SELECT concatWithSeparator(NULL)`), and a `needles` argument that is neither a String nor an
-- Array(String) is rejected with BAD_ARGUMENTS (`needles` is documented as `String` or
-- `Array(String)` in the FunctionDocumentation of hasAnyTokens and of hasAllTokens).

-- Built with one argument only: there is no `needles` argument to read.
SELECT hasAnyTokens(NULL);
SELECT hasAllTokens(NULL);

-- Built with a `needles` argument that carries no column, because it is not a constant.
SELECT hasAnyTokens(NULL, materialize('a'));
SELECT hasAllTokens(NULL, materialize('a'));

-- A Dynamic haystack makes the adaptor resolve the function again while the query runs, with the
-- real columns of the block: `needles` is then a non-constant column that has one row.
SELECT hasAnyTokens(d, materialize('a b'), 'splitByNonAlpha', NULL) FROM (SELECT 'a c'::Dynamic AS d);
SELECT hasAllTokens(d, materialize('a b'), 'splitByNonAlpha', NULL) FROM (SELECT 'a c'::Dynamic AS d);

-- An element of such a `needles` array that is not a String is rejected.
SELECT hasAnyTokens(d, materialize([1, 2]), 'splitByNonAlpha', NULL) FROM (SELECT 'a c'::Dynamic AS d); -- { serverError BAD_ARGUMENTS }
SELECT hasAllTokens(d, materialize([1, 2]), 'splitByNonAlpha', NULL) FROM (SELECT 'a c'::Dynamic AS d); -- { serverError BAD_ARGUMENTS }
