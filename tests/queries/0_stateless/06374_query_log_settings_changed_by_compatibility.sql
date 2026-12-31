-- Tags: no-random-settings
-- no-random-settings: the test counts the changed settings, and CI injects hundreds of them.

-- The settings changed by `compatibility` are logged in `system.query_log` along with those changed by the query itself.

CREATE TABLE expected (test_case String, settings Map(String, String)) ENGINE = Memory;

INSERT INTO expected SELECT 'only compatibility', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'only compatibility', compatibility = '23.8';

INSERT INTO expected SELECT 'oldest compatibility', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'oldest compatibility', compatibility = '1.1';

INSERT INTO expected SELECT 'future compatibility', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'future compatibility', compatibility = '999.1';

-- `join_algorithm` and `max_insert_block_size` are explicitly set to another value, before and after `compatibility`.
INSERT INTO expected SELECT 'explicit values', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'explicit values', join_algorithm = 'hash', compatibility = '23.8', max_insert_block_size = 12345, max_threads = 3;

SET compatibility = '23.8';
SET join_algorithm = DEFAULT;
INSERT INTO expected SELECT 'reset to default', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'reset to default';

SET compatibility = '25.3';
INSERT INTO expected SELECT 'another compatibility', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'another compatibility';

SET compatibility = '';
INSERT INTO expected SELECT 'no compatibility', mapFromArrays(groupArray(name), groupArray(value)) FROM system.settings WHERE changed AND alias_for = ''
SETTINGS log_comment = 'no compatibility';

SYSTEM FLUSH LOGS query_log;

SELECT
    test_case,
    type,
    length(expected.settings) > 400 AS has_many_settings,
    mapSort(expected.settings) = mapSort(CAST(logged.Settings, 'Map(String, String)')) AS is_same
FROM expected
INNER JOIN system.query_log AS logged ON logged.log_comment = expected.test_case
WHERE logged.current_database = currentDatabase() AND logged.event_date >= yesterday() AND query_kind = 'Insert'
ORDER BY test_case, type;

DROP TABLE expected;
