-- Tags: no-fasttest
-- no-fasttest: NLP functions are not built in the fast test

SELECT tier, default FROM system.settings WHERE name = 'allow_experimental_nlp_functions';

SET allow_experimental_nlp_functions = 0;
SELECT detectLanguage('hello'); -- { serverError SUPPORT_IS_DISABLED }
SELECT detectLanguageMixed('hello'); -- { serverError SUPPORT_IS_DISABLED }
SELECT lemmatize('en', 'wolves'); -- { serverError SUPPORT_IS_DISABLED }
