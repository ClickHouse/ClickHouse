-- Tags: zookeeper, memory-engine

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 0;
SET mutations_sync = 2;

CREATE TABLE t_optional_statistics_memory (n UInt64) ENGINE = Memory;
ALTER TABLE t_optional_statistics_memory ADD STATISTICS n; -- { serverError NOT_IMPLEMENTED }
DROP TABLE t_optional_statistics_memory;

CREATE TABLE t_optional_statistics (n UInt64, s String, a Array(UInt64), untouched UInt64)
ENGINE = MergeTree ORDER BY n SETTINGS auto_statistics_types = 'tdigest,uniq_v2';
INSERT INTO t_optional_statistics VALUES (1, 'x', [], 2);

-- Default types are filtered per column; existing implicit statistics become explicit.
ALTER TABLE t_optional_statistics ADD STATISTICS n, s, a;
SELECT 'resolved', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics' ORDER BY name;

ALTER TABLE t_optional_statistics MATERIALIZE STATISTICS n, s;
SELECT 'materialized', count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_optional_statistics' AND active
    AND column IN ('n', 's') AND statistics != '[]';

-- Disabling automatic statistics removes only the untouched implicit declarations.
ALTER TABLE t_optional_statistics MODIFY SETTING auto_statistics_types = '';
DETACH TABLE t_optional_statistics;
ATTACH TABLE t_optional_statistics;
SELECT 'persisted', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics' ORDER BY name;

-- An empty default list does nothing, including on a column with explicit statistics.
ALTER TABLE t_optional_statistics ADD STATISTICS n, a;
SELECT 'empty defaults', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics' AND name IN ('n', 'a') ORDER BY name;
ALTER TABLE t_optional_statistics ADD STATISTICS missing; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_optional_statistics ADD STATISTICS IF NOT EXISTS missing; -- { serverError ILLEGAL_STATISTICS }

ALTER TABLE t_optional_statistics MODIFY SETTING auto_statistics_types = 'tdigest';
ALTER TABLE t_optional_statistics ADD STATISTICS s, a;
SELECT 'unsupported defaults', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics' AND name IN ('s', 'a') ORDER BY name;
ALTER TABLE t_optional_statistics ADD STATISTICS n; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_optional_statistics ADD STATISTICS IF NOT EXISTS n;
ALTER TABLE t_optional_statistics ADD STATISTICS s TYPE tdigest; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_optional_statistics ADD STATISTICS a TYPE uniq_v2; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_optional_statistics ADD STATISTICS n TYPE tdigest; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t_optional_statistics ADD STATISTICS IF NOT EXISTS n TYPE tdigest;
ALTER TABLE t_optional_statistics ADD STATISTICS n TYPE tdigest, tdigest; -- { serverError INCORRECT_QUERY }
ALTER TABLE t_optional_statistics MODIFY STATISTICS s TYPE uniq_v2;

SET allow_statistics = 0;
ALTER TABLE t_optional_statistics ADD STATISTICS a; -- { serverError INCORRECT_QUERY }
SET allow_statistics = 1;

CREATE TABLE t_optional_statistics_mixed (n UInt64, s String, untouched UInt64, alias_n UInt64 ALIAS n)
ENGINE = MergeTree ORDER BY n SETTINGS auto_statistics_types = 'tdigest';
-- Each command sees settings and columns established by preceding commands.
ALTER TABLE t_optional_statistics_mixed (MODIFY SETTING auto_statistics_types = 'basic'), (ADD STATISTICS n, s);
ALTER TABLE t_optional_statistics_mixed ADD COLUMN added UInt64, ADD STATISTICS added, MODIFY SETTING auto_statistics_types = '';
ALTER TABLE t_optional_statistics_mixed ADD STATISTICS alias_n; -- { serverError INCORRECT_QUERY }
SET allow_non_metadata_alters = 0;
ALTER TABLE t_optional_statistics_mixed ADD STATISTICS untouched TYPE basic;
ALTER TABLE t_optional_statistics_mixed ADD STATISTICS added;
SET allow_non_metadata_alters = 1;
SELECT 'mixed', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics_mixed' AND name != 'alias_n' ORDER BY name;

SELECT parseQueryToJSON(formatQueryFromJSON(parseQueryToJSON(query))) = parseQueryToJSON(query)
FROM values('query String',
    ('ALTER TABLE t ADD STATISTICS a, b'),
    ('ALTER TABLE t ADD STATISTICS IF NOT EXISTS a, b'),
    ('ALTER TABLE t ADD STATISTICS a TYPE tdigest'),
    ('ALTER TABLE t ADD STATISTICS a, ADD COLUMN b UInt64'),
    ('ALTER TABLE t ADD STATISTICS a, b SETTINGS allow_statistics = 1'),
    ('ALTER TABLE t ADD STATISTICS a, b FORMAT Null'),
    ('ALTER TABLE t ADD STATISTICS `ADD`, `TYPE`'));
SELECT position(formatQuerySingleLine('ALTER TABLE t ADD STATISTICS a PARALLEL WITH ALTER TABLE u ADD STATISTICS b'), 'PARALLEL WITH') > 0;
SELECT formatQuerySingleLine('ALTER TABLE t ADD STATISTICS a TYPE'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY STATISTICS a'); -- { serverError SYNTAX_ERROR }

CREATE TABLE t_optional_statistics_r1 (n UInt64, untouched UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/optional_statistics', 'r1')
ORDER BY n SETTINGS auto_statistics_types = 'tdigest';
CREATE TABLE t_optional_statistics_r2 (n UInt64, untouched UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/optional_statistics', 'r2')
ORDER BY n SETTINGS auto_statistics_types = 'tdigest';
ALTER TABLE t_optional_statistics_r1 ADD STATISTICS n;
SYSTEM SYNC REPLICA t_optional_statistics_r2;
ALTER TABLE t_optional_statistics_r2 MODIFY SETTING auto_statistics_types = '';
DETACH TABLE t_optional_statistics_r2;
ATTACH TABLE t_optional_statistics_r2;
SELECT 'replicated', name, if(empty(statistics), 'none', statistics) FROM system.columns
WHERE database = currentDatabase() AND table = 't_optional_statistics_r2' ORDER BY name;

DROP TABLE t_optional_statistics_r2 SYNC;
DROP TABLE t_optional_statistics_r1 SYNC;
DROP TABLE t_optional_statistics_mixed;
DROP TABLE t_optional_statistics;
