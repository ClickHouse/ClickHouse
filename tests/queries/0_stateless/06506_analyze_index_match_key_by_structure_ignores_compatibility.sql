-- `compatibility` does not disable the match of the condition with the key expressions by their structure.
-- The setting can still be disabled explicitly.

SET compatibility = '26.12';
SELECT value FROM system.settings WHERE name = 'analyze_index_match_key_by_structure';

SET compatibility = '27.1';
SET analyze_index_match_key_by_structure = 0;
SET compatibility = '26.12';
SELECT value FROM system.settings WHERE name = 'analyze_index_match_key_by_structure';
