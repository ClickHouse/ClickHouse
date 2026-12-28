-- Tags: no-random-merge-tree-settings

-- A repeated `auto_statistics_types` takes its last value, also after an unrelated `ALTER`.

SET allow_statistics = 1;

DROP TABLE IF EXISTS t_repeated_statistics_types;

CREATE TABLE t_repeated_statistics_types (f UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic,uniq_v2', auto_statistics_types = 'basic';

SELECT 'after CREATE', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

ALTER TABLE t_repeated_statistics_types MODIFY SETTING index_granularity = 8192;

SELECT 'after MODIFY SETTING', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

DETACH TABLE t_repeated_statistics_types;
ATTACH TABLE t_repeated_statistics_types;

SELECT 'after ATTACH', statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_repeated_statistics_types';

DROP TABLE t_repeated_statistics_types;
