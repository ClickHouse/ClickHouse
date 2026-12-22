-- Constant tokenizer parameters of `Nullable` and `LowCardinality` types pass the type validation
-- of `tokens` and `tokensForLikePattern`, so they have to be accepted when the tokenizer is built.

SELECT tokens('abcd', 'ngrams', toNullable(2));
SELECT tokens(materialize('abcd'), 'ngrams', toNullable(2));
SELECT tokens('a,b;c', 'splitByRegexp', toNullable('[,;]'));
SELECT tokens('a,b;c', 'splitByRegexp', toLowCardinality('[,;]'));
SELECT tokens('a,b', 'splitByRegexp', ',', toNullable(true));
SELECT tokens('abcdef', 'sparseGrams', 3, toNullable(4));
SELECT tokensForLikePattern('abcd', 'ngrams', toNullable(2));
SELECT tokens('abcd', 'ngrams', toLowCardinality(toUInt8(2))) SETTINGS allow_suspicious_low_cardinality_types = 1;

-- A literal NULL parameter gives NULL, like a literal NULL tokenizer.
SELECT tokens('abcd', 'ngrams', NULL);
SELECT tokensForLikePattern('abcd', 'ngrams', NULL);

-- A typed NULL parameter is an error, since `Array(String)` cannot be made nullable.
SELECT tokens('abcd', 'ngrams', CAST(NULL AS Nullable(UInt8))); -- { serverError BAD_ARGUMENTS }
SELECT tokens('a,b', 'splitByRegexp', CAST(NULL AS Nullable(String))); -- { serverError BAD_ARGUMENTS }
SELECT tokens('a,b', 'splitByRegexp', CAST(NULL AS LowCardinality(Nullable(String)))); -- { serverError BAD_ARGUMENTS }
SELECT tokens('a,b', 'splitByRegexp', ',', CAST(NULL AS Nullable(UInt8))); -- { serverError BAD_ARGUMENTS }
