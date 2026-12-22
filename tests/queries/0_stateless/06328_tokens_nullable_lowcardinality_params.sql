-- Constant tokenizer parameters of `Nullable` and `LowCardinality` types pass the type validation
-- of `tokens` and `tokensForLikePattern`, so they have to be accepted when the tokenizer is built.

SELECT tokens('abcd', 'ngrams', toNullable(2));
SELECT tokens(materialize('abcd'), 'ngrams', toNullable(2));
SELECT tokens('a,b;c', 'splitByRegexp', toNullable('[,;]'));
SELECT tokens('a,b;c', 'splitByRegexp', toLowCardinality('[,;]'));
SELECT tokens('a,b', 'splitByRegexp', ',', toNullable(true));
SELECT tokens('abcdef', 'sparseGrams', 3, toNullable(4));
SELECT tokensForLikePattern('abcd', 'ngrams', toNullable(2));

SELECT tokens('abcd', 'ngrams', NULL); -- { serverError BAD_ARGUMENTS }
SELECT tokens('abcd', 'ngrams', CAST(NULL AS Nullable(UInt8))); -- { serverError BAD_ARGUMENTS }
SELECT tokens('a,b', 'splitByRegexp', CAST(NULL AS Nullable(String))); -- { serverError BAD_ARGUMENTS }
