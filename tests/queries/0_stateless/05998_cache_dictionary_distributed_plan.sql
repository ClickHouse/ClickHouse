DROP DICTIONARY IF EXISTS dict_plain;
DROP DICTIONARY IF EXISTS dict_simple;
DROP DICTIONARY IF EXISTS dict_complex;
DROP TABLE IF EXISTS t_plain;
DROP TABLE IF EXISTS t_source;

-- The source query of a cache dictionary update reads inside that query, so the read is accounted to it.
CREATE TABLE t_plain (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_plain VALUES (1, 'one'), (2, 'two');

CREATE DICTIONARY dict_plain (id UInt64, value String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_plain' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 16))
LIFETIME(MIN 1000 MAX 1000)
SETTINGS(parallel_replicas_for_non_replicated_merge_tree = 0, make_distributed_plan = 0);

SELECT dictGet('dict_plain', 'value', toUInt64(1));

SYSTEM FLUSH LOGS query_log;
SELECT count() > 0, min(ProfileEvents['SelectedRows']) > 0
FROM system.query_log
WHERE event_date >= yesterday() AND is_internal = 1 AND type = 'QueryFinish'
    AND current_database IN ['default', currentDatabase()]
    AND query LIKE '%' || currentDatabase() || '%t_plain%WHERE%';

CREATE TABLE t_source (id UInt64, key String, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_source VALUES (1, 'a', 'one'), (2, 'b', 'two');

-- The update worker of a cache dictionary runs the source query; as a distributed plan it needs the query context.
CREATE DICTIONARY dict_simple (id UInt64, value String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_source' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 16))
LIFETIME(MIN 1000 MAX 1000)
SETTINGS(make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0);

SELECT number, dictGet('dict_simple', 'value', number) FROM numbers(4) ORDER BY number;

CREATE DICTIONARY dict_complex (id UInt64, key String, value String DEFAULT 'none')
PRIMARY KEY id, key
SOURCE(CLICKHOUSE(TABLE 't_source' DB currentDatabase()))
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 16))
LIFETIME(MIN 1000 MAX 1000)
SETTINGS(make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0);

SELECT dictGet('dict_complex', 'value', (toUInt64(1), 'a')), dictGet('dict_complex', 'value', (toUInt64(2), 'x'));

DROP DICTIONARY dict_plain;
DROP DICTIONARY dict_simple;
DROP DICTIONARY dict_complex;
DROP TABLE t_plain;
DROP TABLE t_source;
