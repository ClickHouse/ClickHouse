-- Tags: no-fasttest
-- no-fasttest: NLP functions are not built in the fast test

SET allow_experimental_nlp_functions = 1;

-- Non-constant argument, including an empty string.
SELECT w, lemmatize('en', w), length(lemmatize('en', w)) FROM (SELECT arrayJoin(['wolves', 'children', 'mice', 'went', 'studies', '']) AS w);

-- Short words: the suffix match must stop without overflowing the position.
SELECT w, lemmatize('en', w) FROM (SELECT arrayJoin(['g', 'a', 'i', 'x', 'gs', 'is']) AS w);

-- Words longer than 250 bytes are not truncated.
SELECT length(lemmatize('en', repeat('x', 300) || 'wolves')), lemmatize('en', repeat('x', 300) || 'wolves') = repeat('x', 300) || 'wolf';

SELECT lemmatize('xx', 'wolves'); -- { serverError INVALID_CONFIG_PARAMETER }
