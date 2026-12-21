SELECT hasAnyTokens('a', 'a', NULL), hasAllTokens('a', 'a', NULL), tokens('a b', NULL);
SELECT hasPhrase('a', 'a', NULL);
WITH CAST(NULL AS Nullable(String)) AS tok
SELECT hasAnyTokens('a', 'a', tok), hasAllTokens('a', 'a', tok);
SELECT hasPhrase('a', 'a', CAST(NULL AS Nullable(String)));
SELECT tokens('a b', CAST(NULL AS Nullable(String))); -- { serverError BAD_ARGUMENTS }

SELECT hasAnyTokens('a', 'a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hasAllTokens('a', 'a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT tokens('a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT tokens('abc', 'ngrams', 2);

CREATE TABLE null_tokenizer (s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO null_tokenizer VALUES ('a b'), ('b');

SELECT count() FROM null_tokenizer WHERE hasAnyTokens(s, 'a', NULL);
SELECT count() FROM null_tokenizer WHERE hasPhrase(s, 'a', NULL);
SELECT count() FROM null_tokenizer WHERE hasAllTokens(s, 'a', NULL);
SELECT count() FROM null_tokenizer WHERE hasAnyTokens(s, 'a', 'splitByNonAlpha');
SELECT count() FROM null_tokenizer WHERE hasPhrase(s, 'a', 'splitByNonAlpha');
SELECT count() FROM null_tokenizer WHERE hasAllTokens(s, 'a b', 'splitByNonAlpha');

DROP TABLE null_tokenizer;
