SET allow_experimental_nlp_functions = 1, allow_experimental_hash_functions = 1, allow_experimental_iceberg_compaction = 1;
SELECT getSetting('allow_nlp_functions'), getSetting('allow_hash_functions'), getSetting('allow_iceberg_compaction');

SET allow_nlp_functions = 0, allow_hash_functions = 0, allow_iceberg_compaction = 0;
SELECT getSetting('allow_experimental_nlp_functions'), getSetting('allow_experimental_hash_functions'), getSetting('allow_experimental_iceberg_compaction');

SELECT name, alias_for FROM system.settings
WHERE name IN ('allow_experimental_nlp_functions', 'allow_experimental_hash_functions', 'allow_experimental_iceberg_compaction')
ORDER BY name;
