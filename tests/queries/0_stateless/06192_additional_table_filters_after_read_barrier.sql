-- Random settings limits: query_plan_merge_filters=(1, None)

-- `additional_table_filters` that the read cannot take (a column outside the PREWHERE contract of the read, `arrayJoin`, a row
-- policy after the read, a serialized plan) run after the read, so neither PREWHERE, a condition moved to PREWHERE nor an
-- ALIAS column may run before them on the rows they reject.

SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_query_condition_cache = 0;

DROP ROW POLICY IF EXISTS p_06192_policy ON t_policy;
DROP ROW POLICY IF EXISTS p_06192_alias ON t_alias_policy;
DROP ROW POLICY IF EXISTS p_06192_set ON v_set_intersect;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS m_view;
DROP TABLE IF EXISTS v_merge_child;
DROP TABLE IF EXISTS t_merge_view_base;
DROP TABLE IF EXISTS d;
DROP TABLE IF EXISTS v;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_alias;
DROP TABLE IF EXISTS t_log;
DROP TABLE IF EXISTS t_policy;
DROP TABLE IF EXISTS t_mt;
DROP TABLE IF EXISTS t_view_base;
DROP TABLE IF EXISTS t_alias_policy;
DROP TABLE IF EXISTS t_alias_atf;
DROP TABLE IF EXISTS t_proj;
DROP TABLE IF EXISTS v_set_intersect;
DROP TABLE IF EXISTS v_set_except;
DROP TABLE IF EXISTS t_set_base;

CREATE TABLE t (tenant String DEFAULT 'a', payload String) ENGINE = Memory;
INSERT INTO t VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');

-- The hidden row throws without the filter.
SELECT count() FROM t PREWHERE toUInt64(payload) > 10; -- { serverError CANNOT_PARSE_TEXT }

SELECT 'prewhere', count() FROM t PREWHERE toUInt64(payload) > 10 SETTINGS additional_table_filters = {'t': 'tenant = \'a\''};
SELECT 'where', count() FROM t WHERE toUInt64(payload) > 10
SETTINGS short_circuit_function_evaluation = 'disable', additional_table_filters = {'t': 'tenant = \'a\''};
SELECT 'throwIf', count() FROM t WHERE NOT throwIf(payload = 'secret')
SETTINGS short_circuit_function_evaluation = 'disable', additional_table_filters = {'t': 'tenant = \'a\''};
-- A condition that is safe on the rejected rows is still moved to PREWHERE.
SELECT 'movable condition in prewhere', count() > 0 FROM (EXPLAIN actions = 1 SELECT count() FROM t WHERE payload != 'zzz'
    SETTINGS additional_table_filters = {'t': 'tenant = \'a\''}) WHERE explain ILIKE '%Prewhere filter column%';

CREATE TABLE t_alias (tenant String DEFAULT 'a', payload String, parsed UInt64 ALIAS toUInt64(payload)) ENGINE = Memory;
INSERT INTO t_alias (tenant, payload) VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
SELECT 'alias', sum(parsed) FROM t_alias SETTINGS query_plan_enable_optimizations = 0, additional_table_filters = {'t_alias': 'tenant = \'a\''};

CREATE TABLE t_log (visible UInt8, payload String) ENGINE = Log;
INSERT INTO t_log VALUES (1, '5'), (1, '20'), (0, 'secret'), (1, '30');
SELECT 'log', count() FROM t_log WHERE toUInt64(payload) > 10 AND toUInt64(payload) < 100
SETTINGS additional_table_filters = {'t_log': 'visible'};

-- The row policy runs first, then `additional_table_filters`, as two steps.
CREATE TABLE t_policy (tenant String DEFAULT 'a', payload String) ENGINE = Memory;
INSERT INTO t_policy VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
CREATE ROW POLICY p_06192_policy ON t_policy USING tenant = 'a' TO ALL;
SELECT 'policy then filter', count() FROM t_policy
SETTINGS short_circuit_function_evaluation = 'disable', additional_table_filters = {'t_policy': 'toUInt64(payload) > 10'};
SELECT 'policy and filter steps',
    countIf(explain LIKE '%Filter (Row-level security filter)%'), countIf(explain LIKE '%Filter (additional filter)%')
FROM (EXPLAIN SELECT count() FROM t_policy SETTINGS additional_table_filters = {'t_policy': 'payload != \'zzz\''});

CREATE TABLE t_mt (tenant String, payload String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_mt VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
SELECT 'array join', count() FROM t_mt PREWHERE toUInt64(payload) > 10
SETTINGS additional_table_filters = {'t_mt': 'arrayJoin([tenant]) = \'a\''};
SELECT 'array join lowered', count() FROM t_mt PREWHERE toUInt64(payload) > 10
SETTINGS query_plan_lower_array_join_function = 1, additional_table_filters = {'t_mt': 'arrayJoin([tenant]) = \'a\''};
SELECT 'array join where', count() FROM t_mt WHERE toUInt64(payload) > 10
SETTINGS short_circuit_function_evaluation = 'disable', additional_table_filters = {'t_mt': 'arrayJoin([tenant]) = \'a\''};
SELECT 'array join where lowered', count() FROM t_mt WHERE toUInt64(payload) > 10
SETTINGS query_plan_lower_array_join_function = 1, short_circuit_function_evaluation = 'disable',
    additional_table_filters = {'t_mt': 'arrayJoin([tenant]) = \'a\''};
-- A filter the read can take keeps the PREWHERE in the read.
SELECT 'pushable filter keeps prewhere', count() > 0 FROM (EXPLAIN actions = 1
    SELECT count() FROM t_mt PREWHERE payload != 'zzz' WHERE toUInt64(payload) > 10 SETTINGS additional_table_filters = {'t_mt': 'tenant = \'a\''})
WHERE explain ILIKE '%Prewhere filter column%';

CREATE TABLE m (tenant String, payload String) ENGINE = Merge(currentDatabase(), '^t$');
SELECT 'merge', count() FROM m PREWHERE toUInt64(payload) > 10 SETTINGS additional_table_filters = {'m': 'tenant = \'a\''};
CREATE TABLE t_merge_view_base (tenant String, payload String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_merge_view_base VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
CREATE VIEW v_merge_child AS SELECT tenant, payload FROM t_merge_view_base;
CREATE TABLE m_view (tenant String, payload String) ENGINE = Merge(currentDatabase(), '^v_merge_child$');
SELECT 'merge over view', count() FROM m_view WHERE toUInt64(payload) > 10
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 0,
    additional_table_filters = {'m_view': 'tenant = \'a\''};

CREATE TABLE t_view_base (tenant String, payload String) ENGINE = Memory;
INSERT INTO t_view_base VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
CREATE VIEW v AS SELECT tenant, payload FROM t_view_base;
SELECT count() FROM v PREWHERE toUInt64(payload) > 10 SETTINGS additional_table_filters = {'v': 'tenant = \'a\''}; -- { serverError ILLEGAL_PREWHERE }

CREATE TABLE d (tenant String, payload String) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
SELECT 'distributed', count() FROM d PREWHERE toUInt64(payload) > 10 SETTINGS additional_table_filters = {'d': 'tenant = \'a\''};

SELECT 'serialized plan', count() FROM cluster('test_shard_localhost', currentDatabase(), t) PREWHERE toUInt64(payload) > 10
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, additional_table_filters = {'t': 'tenant = \'a\''};
SELECT 'serialized plan merge tree', count() FROM cluster('test_shard_localhost', currentDatabase(), t_mt) PREWHERE toUInt64(payload) > 10
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, additional_table_filters = {'t_mt': 'tenant = \'a\''};

-- A projection would apply all the conditions at once.
CREATE TABLE t_proj (tenant String, payload String, PROJECTION p (SELECT tenant, payload, count() GROUP BY tenant, payload))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_proj VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
SELECT 'projection', payload, count() FROM cluster('test_shard_localhost', currentDatabase(), t_proj) WHERE toUInt64(payload) > 10
GROUP BY payload ORDER BY payload
SETTINGS log_comment = '06192_projection', serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable',
    optimize_use_projections = 1, additional_table_filters = {'t_proj': 'tenant = \'a\' AND throwIf(tenant = \'zz\') = 0'};
SYSTEM FLUSH LOGS query_log;
SELECT 'projection not used', countIf(notEmpty(projections)) FROM system.query_log
WHERE has(databases, currentDatabase()) AND log_comment = '06192_projection' AND type = 'QueryFinish' AND is_initial_query = 0
    AND event_date >= yesterday();
-- Also when the whole filter is in PREWHERE.
CREATE TABLE t_proj_normal (tenant String, payload String, PROJECTION p (SELECT tenant, payload ORDER BY tenant))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_proj_normal VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
SELECT count() FROM cluster('test_shard_localhost', currentDatabase(), t_proj_normal) WHERE toUInt64(payload) > 10
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0, short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 0,
    optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, optimize_use_projections = 1, force_optimize_projection = 1,
    additional_table_filters = {'t_proj_normal': 'tenant = \'a\''}; -- { serverError PROJECTION_NOT_USED }

-- A filter computes the ALIAS columns it reads itself.
CREATE TABLE t_alias_policy (payload String, z UInt64 ALIAS lengthUTF8(payload)) ENGINE = Memory;
INSERT INTO t_alias_policy VALUES ('5'), ('20'), ('secret'), ('30');
CREATE ROW POLICY p_06192_alias ON t_alias_policy USING z > 1 TO ALL;
SELECT 'policy reads alias', sum(z) FROM t_alias_policy;
CREATE TABLE t_alias_atf (payload String, z UInt64 ALIAS lengthUTF8(payload)) ENGINE = Memory;
INSERT INTO t_alias_atf VALUES ('5'), ('20'), ('secret'), ('30');
SELECT 'filter reads alias', sum(z) FROM t_alias_atf SETTINGS additional_table_filters = {'t_alias_atf': 'z > 1'};

-- INTERSECT and EXCEPT keep the filter after the read in every branch.
CREATE TABLE t_set_base (tenant String, payload String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_set_base VALUES ('a', '5'), ('a', '20'), ('b', 'secret'), ('a', '30');
CREATE VIEW v_set_intersect AS SELECT tenant, payload FROM t_set_base INTERSECT SELECT tenant, payload FROM t_set_base;
CREATE VIEW v_set_except AS SELECT tenant, payload FROM t_set_base EXCEPT SELECT tenant, payload FROM t_set_base WHERE payload = '5';
SELECT 'intersect view', tenant, payload FROM v_set_intersect WHERE toUInt64(payload) > 10 ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 0,
    additional_table_filters = {'v_set_intersect': 'tenant = \'a\''};
SELECT 'except view', tenant, payload FROM v_set_except WHERE toUInt64(payload) > 10 ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 0,
    additional_table_filters = {'v_set_except': 'tenant = \'a\''};
CREATE ROW POLICY p_06192_set ON v_set_intersect USING tenant = 'a' TO ALL;
SELECT 'intersect view policy', tenant, payload FROM v_set_intersect WHERE toUInt64(payload) > 10 ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 0;
DROP ROW POLICY p_06192_set ON v_set_intersect;

DROP ROW POLICY p_06192_policy ON t_policy;
DROP ROW POLICY p_06192_alias ON t_alias_policy;
DROP TABLE m;
DROP TABLE m_view;
DROP TABLE v_merge_child;
DROP TABLE t_merge_view_base;
DROP TABLE d;
DROP TABLE v;
DROP TABLE t;
DROP TABLE t_alias;
DROP TABLE t_log;
DROP TABLE t_policy;
DROP TABLE t_mt;
DROP TABLE t_view_base;
DROP TABLE t_alias_policy;
DROP TABLE t_alias_atf;
DROP TABLE t_proj;
DROP TABLE t_proj_normal;
DROP TABLE v_set_intersect;
DROP TABLE v_set_except;
DROP TABLE t_set_base;
