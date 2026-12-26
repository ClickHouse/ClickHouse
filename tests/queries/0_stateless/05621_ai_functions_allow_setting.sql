-- `allow_ai_functions` gates every AI function.

SELECT value FROM system.settings WHERE name = 'allow_ai_functions';

-- An older `compatibility` does not disable AI functions.
SELECT getSetting('allow_ai_functions') SETTINGS compatibility = '26.6';

-- `allow_experimental_ai_functions` is an alias.
SELECT aiGenerate('x') SETTINGS allow_experimental_ai_functions = 0; -- { serverError SUPPORT_IS_DISABLED }

SET allow_ai_functions = 0;

SELECT aiGenerate('x'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiClassify('x', ['a', 'b']); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiFilter('x', 'y'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiExtract('x', 'y'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiTranslate('x', 'de'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiRedact('x'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiEmbed('x', 'm'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiSimilarity('x', 'y', 'm'); -- { serverError SUPPORT_IS_DISABLED }
SELECT aiRelevance('x', 'y') SETTINGS allow_experimental_ai_relevance_function = 1; -- { serverError SUPPORT_IS_DISABLED }

-- A lambda named like an AI function is not the function.
WITH (x -> x + 1) AS aiGenerate SELECT arrayMap(aiGenerate, [1]);
WITH (x -> x + 1) AS aiEmbed SELECT arrayMap(aiEmbed, [1]);
WITH (x -> x + 1) AS aiSimilarity SELECT arrayMap(aiSimilarity, [1]);
WITH (x -> x + 1) AS aiRelevance SELECT arrayMap(aiRelevance, [1]) SETTINGS allow_experimental_ai_relevance_function = 1;
SELECT arrayMap(aiGenerate, [x]) FROM (SELECT '' AS x WHERE 0); -- { serverError SUPPORT_IS_DISABLED }

-- Enabled: the function is created and fails later, on the missing credentials.
SELECT aiGenerate(x) FROM (SELECT '' AS x WHERE 0) SETTINGS allow_ai_functions = 1; -- { serverError BAD_ARGUMENTS }

-- Nor does it need `allow_experimental_ai_relevance_function`, unlike the function.
SET allow_ai_functions = 1, allow_experimental_ai_relevance_function = 0;
WITH (x -> x + 1) AS aiRelevance SELECT arrayMap(aiRelevance, [1]);
SELECT arrayMap(aiRelevance, [x]) FROM (SELECT '' AS x WHERE 0); -- { serverError SUPPORT_IS_DISABLED }
