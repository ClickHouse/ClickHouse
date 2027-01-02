-- Test ALTER TABLE ... ADD STATISTICS without TYPE (uses table's effective auto_statistics_types)

SET allow_statistics = 1;
SET mutations_sync = 1;

SELECT '--- 1. Default auto_statistics_types & per-column filtering ---';
DROP TABLE IF EXISTS t_stats_default;
CREATE TABLE t_stats_default
(
    id UInt64,
    user_id UInt64,
    type String,
    tags Array(String),
    untouched UInt64,
    alias_col UInt64 ALIAS id + 1
)
ENGINE = MergeTree ORDER BY id;

ALTER TABLE t_stats_default ADD STATISTICS alias_col; -- { serverError INCORRECT_QUERY }
ALTER TABLE t_stats_default ADD STATISTICS user_id, type, tags;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_default' ORDER BY name;
SELECT create_table_query LIKE '%`user_id` UInt64 STATISTICS(basic, uniq_v2)%'
    AND create_table_query LIKE '%`type` String STATISTICS(basic, uniq_v2)%'
    AND create_table_query LIKE '%`tags` Array(String) STATISTICS(basic)%'
    AND create_table_query NOT LIKE '%`untouched` UInt64 STATISTICS%'
FROM system.tables WHERE database = currentDatabase() AND name = 't_stats_default';

INSERT INTO t_stats_default VALUES (1, 10, 'click', ['a'], 100), (2, 20, 'view', [], 200);
ALTER TABLE t_stats_default MATERIALIZE STATISTICS user_id, type, tags;

ALTER TABLE t_stats_default MODIFY SETTING auto_statistics_types = '';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_default' ORDER BY name;
SELECT formatQuerySingleLine('ALTER TABLE t_stats_default ADD STATISTICS user_id, type');

SELECT '--- 2. Custom auto_statistics_types, IF NOT EXISTS, and multi-command ALTER ---';
DROP TABLE IF EXISTS t_stats_custom;
CREATE TABLE t_stats_custom
(
    id UInt64,
    f64 Float64 STATISTICS(basic),
    s String,
    arr Array(UInt64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS auto_statistics_types = 'basic, tdigest, uniq_v2';

ALTER TABLE t_stats_custom ADD STATISTICS f64; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_stats_custom ADD STATISTICS IF NOT EXISTS f64;
ALTER TABLE t_stats_custom ADD STATISTICS s, arr;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_custom' ORDER BY name;

-- The types are resolved before the `ALTER`, so the setting cannot be changed by the same query.
ALTER TABLE t_stats_custom (MODIFY SETTING auto_statistics_types = 'tdigest'), (ADD STATISTICS id); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_stats_custom (RESET SETTING auto_statistics_types), (ADD STATISTICS id); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_stats_custom MODIFY SETTING auto_statistics_types = 'tdigest';
ALTER TABLE t_stats_custom ADD STATISTICS id;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_custom' AND name = 'id';

ALTER TABLE t_stats_custom (ADD COLUMN new_col UInt64), (ADD STATISTICS new_col);
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_custom' AND name = 'new_col';

SELECT '--- 3. Error cases ---';
DROP TABLE IF EXISTS t_stats_err;
CREATE TABLE t_stats_err (id UInt64, s String, ip IPv4) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
ALTER TABLE t_stats_err ADD STATISTICS id; -- { serverError ILLEGAL_STATISTICS }

ALTER TABLE t_stats_err MODIFY SETTING auto_statistics_types = 'tdigest';
ALTER TABLE t_stats_err ADD STATISTICS s; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_stats_err ADD STATISTICS ip; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_stats_err ADD STATISTICS id, s; -- { serverError ILLEGAL_STATISTICS }
SELECT create_table_query NOT LIKE '%`id` UInt64 STATISTICS%' FROM system.tables WHERE database = currentDatabase() AND name = 't_stats_err';

ALTER TABLE t_stats_default ADD STATISTICS no_such_col; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_stats_default MODIFY STATISTICS user_id; -- { clientError SYNTAX_ERROR }
ALTER TABLE t_stats_default ADD STATISTICS untouched TYPE; -- { clientError SYNTAX_ERROR }
ALTER TABLE t_stats_default ADD STATISTICS untouched SETTINGS allow_statistics = 0; -- { serverError INCORRECT_QUERY }

DROP TABLE IF EXISTS t_stats_mem;
CREATE TABLE t_stats_mem (id UInt64) ENGINE = Memory;
ALTER TABLE t_stats_mem ADD STATISTICS id; -- { serverError NOT_IMPLEMENTED }

SELECT '--- 4. Later commands of the same ALTER see the added statistics ---';
DROP TABLE IF EXISTS t_stats_multi;
CREATE TABLE t_stats_multi (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'tdigest';

ALTER TABLE t_stats_multi (ADD STATISTICS id), (DROP STATISTICS id);
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_multi' ORDER BY name;

-- `CLEAR STATISTICS` removes only the data, the declaration stays.
ALTER TABLE t_stats_multi (ADD STATISTICS id), (CLEAR STATISTICS id);
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_multi' ORDER BY name;

SELECT '--- 5. Through an `Alias` table, the types of the target table are used ---';
DROP TABLE IF EXISTS t_stats_alias;
CREATE TABLE t_stats_alias ENGINE = Alias('t_stats_multi');
ALTER TABLE t_stats_multi DROP STATISTICS id;
ALTER TABLE t_stats_alias ADD STATISTICS id;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't_stats_multi' ORDER BY name;

DROP TABLE t_stats_alias;
DROP TABLE t_stats_default;
DROP TABLE t_stats_custom;
DROP TABLE t_stats_err;
DROP TABLE t_stats_mem;
DROP TABLE t_stats_multi;
