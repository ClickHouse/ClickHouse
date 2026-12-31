-- A row policy's subqueries must see whole tables and return whole results, whatever limits, overflow modes and
-- `additional_table_filters` the reader sets. With an overflow mode of `break` the deny list of `NOT IN` used to be
-- cut short, and the policy returned the rows whose keys were dropped. Each case below must either return only the
-- allowed ids 1, 6, 7 or throw.
--
-- The deny list `rp_denied` is filled by separate INSERTs: a `break` limit stops only between blocks, so with one
-- block every case would pass without the fix.

DROP TABLE IF EXISTS rp_alias;
DROP TABLE IF EXISTS rp_alias_qualified;
DROP TABLE IF EXISTS rp_alias_quoted;
DROP TABLE IF EXISTS rp_denied;
DROP TABLE IF EXISTS rp_denied2;
DROP TABLE IF EXISTS rp_allowed;
DROP TABLE IF EXISTS rp_plain;
DROP TABLE IF EXISTS rp_set;
DROP TABLE IF EXISTS rp_distinct;
DROP TABLE IF EXISTS rp_group;
DROP TABLE IF EXISTS rp_sort;
DROP TABLE IF EXISTS rp_join;
DROP TABLE IF EXISTS rp_nested;
DROP TABLE IF EXISTS rp_literal;
DROP TABLE IF EXISTS rp_allow;
DROP TABLE IF EXISTS rp_scalar;
DROP TABLE IF EXISTS rp_inner;
DROP TABLE IF EXISTS rp_inner_scalar;
DROP TABLE IF EXISTS rp_definer;
DROP TABLE IF EXISTS rp_invoker;
DROP TABLE IF EXISTS rp_merge_set;
DROP TABLE IF EXISTS rp_merge_distinct;
DROP TABLE IF EXISTS rp_base;
DROP TABLE IF EXISTS rp_read;
DROP TABLE IF EXISTS rp_denied_dist;
DROP TABLE IF EXISTS rp_denied_mt;
DROP TABLE IF EXISTS rp_pr;
DROP TABLE IF EXISTS rp_pr_nested;
DROP TABLE IF EXISTS rp_view_scalar_inv;
DROP TABLE IF EXISTS rp_view_scalar_def;
DROP TABLE IF EXISTS rp_proj;
DROP TABLE IF EXISTS rp_proj_scalar;
DROP TABLE IF EXISTS rp_proj_lambda;
DROP TABLE IF EXISTS rp_proj_lambda_const;
DROP TABLE IF EXISTS rp_in_table;
DROP TABLE IF EXISTS rp_filter;
DROP TABLE IF EXISTS rp_transfer;
DROP TABLE IF EXISTS rp_hint;
DROP VIEW IF EXISTS rp_view_set;
DROP VIEW IF EXISTS rp_view_distinct;
DROP VIEW IF EXISTS rp_view_read;
DROP VIEW IF EXISTS rp_view_read_policy;
DROP VIEW IF EXISTS rp_view_in_table;
DROP VIEW IF EXISTS rp_denied_view;
DROP VIEW IF EXISTS rp_dv_definer;
DROP VIEW IF EXISTS rp_dv_invoker;

CREATE TABLE rp_denied (id UInt64) ENGINE = Memory;
INSERT INTO rp_denied VALUES (2);
INSERT INTO rp_denied VALUES (3);
INSERT INTO rp_denied VALUES (4);
INSERT INTO rp_denied VALUES (5);

CREATE TABLE rp_denied2 (id UInt64) ENGINE = Memory;
INSERT INTO rp_denied2 VALUES (2);
INSERT INTO rp_denied2 VALUES (3);
INSERT INTO rp_denied2 VALUES (4);
INSERT INTO rp_denied2 VALUES (5);

CREATE TABLE rp_denied_mt (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO rp_denied_mt VALUES (2);
INSERT INTO rp_denied_mt VALUES (3);
INSERT INTO rp_denied_mt VALUES (4);
INSERT INTO rp_denied_mt VALUES (5);

CREATE TABLE rp_denied_dist AS rp_denied_mt ENGINE = Distributed(test_shard_localhost, currentDatabase(), rp_denied_mt);

CREATE TABLE rp_filter (id UInt64) ENGINE = Memory;
INSERT INTO rp_filter VALUES (2);
INSERT INTO rp_filter VALUES (3);
INSERT INTO rp_filter VALUES (4);
INSERT INTO rp_filter VALUES (5);

CREATE TABLE rp_allowed (id UInt64) ENGINE = Memory;
INSERT INTO rp_allowed VALUES (1);
INSERT INTO rp_allowed VALUES (6);
INSERT INTO rp_allowed VALUES (7);

CREATE TABLE rp_plain (id UInt64, payload String) ENGINE = Memory;
INSERT INTO rp_plain SELECT number + 1, toString(number + 1) FROM numbers(7);

CREATE TABLE rp_set AS rp_plain;
CREATE TABLE rp_distinct AS rp_plain;
CREATE TABLE rp_group AS rp_plain;
CREATE TABLE rp_sort AS rp_plain;
CREATE TABLE rp_join AS rp_plain;
CREATE TABLE rp_nested AS rp_plain;
CREATE TABLE rp_literal AS rp_plain;
CREATE TABLE rp_allow AS rp_plain;
CREATE TABLE rp_scalar AS rp_plain;
CREATE TABLE rp_inner AS rp_plain;
CREATE TABLE rp_inner_scalar AS rp_plain;
CREATE TABLE rp_definer AS rp_plain;
CREATE TABLE rp_invoker AS rp_plain;
CREATE TABLE rp_base AS rp_plain;
CREATE TABLE rp_read AS rp_plain;
CREATE TABLE rp_pr AS rp_plain;
CREATE TABLE rp_pr_nested AS rp_plain;
CREATE TABLE rp_view_scalar_inv AS rp_plain;
CREATE TABLE rp_view_scalar_def AS rp_plain;
CREATE TABLE rp_in_table AS rp_plain;
CREATE TABLE rp_transfer AS rp_plain;
CREATE TABLE rp_hint AS rp_plain;
CREATE TABLE rp_alias (id UInt64, payload String, hidden UInt8 ALIAS id IN rp_denied) ENGINE = Memory;
CREATE TABLE rp_alias_qualified AS rp_alias;
CREATE TABLE rp_alias_quoted (id UInt64, payload String, a Tuple(v UInt8) ALIAS tuple(id IN rp_denied)) ENGINE = Memory;
INSERT INTO rp_set SELECT * FROM rp_plain;
INSERT INTO rp_distinct SELECT * FROM rp_plain;
INSERT INTO rp_group SELECT * FROM rp_plain;
INSERT INTO rp_sort SELECT * FROM rp_plain;
INSERT INTO rp_join SELECT * FROM rp_plain;
INSERT INTO rp_nested SELECT * FROM rp_plain;
INSERT INTO rp_literal SELECT * FROM rp_plain;
INSERT INTO rp_allow SELECT * FROM rp_plain;
INSERT INTO rp_scalar SELECT * FROM rp_plain;
INSERT INTO rp_inner SELECT * FROM rp_plain;
INSERT INTO rp_inner_scalar SELECT * FROM rp_plain;
INSERT INTO rp_definer SELECT * FROM rp_plain;
INSERT INTO rp_invoker SELECT * FROM rp_plain;
INSERT INTO rp_base SELECT * FROM rp_plain;
INSERT INTO rp_read SELECT * FROM rp_plain;
INSERT INTO rp_pr SELECT * FROM rp_plain;
INSERT INTO rp_pr_nested SELECT * FROM rp_plain;
INSERT INTO rp_view_scalar_inv SELECT * FROM rp_plain;
INSERT INTO rp_view_scalar_def SELECT * FROM rp_plain;
INSERT INTO rp_in_table SELECT * FROM rp_plain;
INSERT INTO rp_transfer SELECT * FROM rp_plain;
INSERT INTO rp_hint SELECT * FROM rp_plain;
INSERT INTO rp_alias (id, payload) SELECT * FROM rp_plain;
INSERT INTO rp_alias_qualified (id, payload) SELECT * FROM rp_plain;
INSERT INTO rp_alias_quoted (id, payload) SELECT * FROM rp_plain;

CREATE TABLE rp_proj (id UInt64, payload String, PROJECTION by_payload (SELECT id, payload ORDER BY payload)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE rp_proj_scalar (id UInt64, payload String, PROJECTION by_payload (SELECT id, payload ORDER BY payload)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE rp_proj_lambda (id UInt64, payload String, PROJECTION by_payload (SELECT id, payload ORDER BY payload)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE rp_proj_lambda_const (id UInt64, payload String, PROJECTION by_payload (SELECT id, payload ORDER BY payload)) ENGINE = MergeTree ORDER BY id;
INSERT INTO rp_proj SELECT * FROM rp_plain;
INSERT INTO rp_proj_scalar SELECT * FROM rp_plain;
INSERT INTO rp_proj_lambda SELECT * FROM rp_plain;
INSERT INTO rp_proj_lambda_const SELECT * FROM rp_plain;

CREATE TABLE rp_merge_set (id UInt64, payload String) ENGINE = Merge(currentDatabase(), '^rp_set$');
CREATE TABLE rp_merge_distinct (id UInt64, payload String) ENGINE = Merge(currentDatabase(), '^rp_distinct$');

CREATE VIEW rp_view_set AS SELECT id, payload FROM rp_base;
CREATE VIEW rp_view_distinct AS SELECT id, payload FROM rp_base;
CREATE VIEW rp_view_read AS SELECT number + 1 AS id FROM numbers(7);
CREATE VIEW rp_view_read_policy AS SELECT number + 1 AS id FROM numbers(7);
CREATE VIEW rp_view_in_table AS SELECT number + 1 AS id FROM numbers(7);
CREATE VIEW rp_denied_view AS SELECT number + 2 AS id FROM numbers(4);

CREATE VIEW rp_dv_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER
    AS SELECT DISTINCT id FROM rp_denied SETTINGS distinct_overflow_mode = 'break';
CREATE VIEW rp_dv_invoker SQL SECURITY INVOKER
    AS SELECT DISTINCT id FROM rp_denied SETTINGS distinct_overflow_mode = 'break';

-- Row policies are keyed on {name, database, table}, so DROP TABLE does not remove them.
DROP ROW POLICY IF EXISTS rp_p ON rp_set, rp_distinct, rp_group, rp_sort, rp_join, rp_nested, rp_literal, rp_allow, rp_scalar,
    rp_inner, rp_inner_scalar, rp_definer, rp_invoker, rp_view_set, rp_view_distinct, rp_view_read, rp_view_read_policy, rp_view_in_table, rp_read, rp_pr, rp_pr_nested,
    rp_view_scalar_inv, rp_view_scalar_def, rp_proj, rp_proj_scalar, rp_proj_lambda, rp_proj_lambda_const, rp_in_table, rp_alias, rp_alias_qualified, rp_alias_quoted, rp_transfer, rp_hint;

CREATE ROW POLICY rp_p ON rp_set USING id NOT IN (SELECT id FROM rp_denied) TO ALL;
CREATE ROW POLICY rp_p ON rp_distinct USING id NOT IN (SELECT DISTINCT id FROM rp_denied) TO ALL;
CREATE ROW POLICY rp_p ON rp_group USING id NOT IN (SELECT id FROM rp_denied GROUP BY id) TO ALL;
CREATE ROW POLICY rp_p ON rp_sort USING id NOT IN (SELECT id FROM rp_denied ORDER BY id) TO ALL;
CREATE ROW POLICY rp_p ON rp_join USING id NOT IN (SELECT d.id FROM rp_denied AS d INNER JOIN rp_denied2 AS e USING (id)) TO ALL;
CREATE ROW POLICY rp_p ON rp_nested USING id NOT IN (SELECT id FROM (SELECT DISTINCT id FROM rp_denied)) TO ALL;
CREATE ROW POLICY rp_p ON rp_literal USING id NOT IN (2, 3, 4, 5) TO ALL;
CREATE ROW POLICY rp_p ON rp_allow USING id IN (SELECT id FROM rp_allowed) TO ALL;
CREATE ROW POLICY rp_p ON rp_scalar USING NOT has((SELECT groupArray(id) FROM (SELECT DISTINCT id FROM rp_denied)), id) TO ALL;
CREATE ROW POLICY rp_p ON rp_inner USING id NOT IN (SELECT DISTINCT id FROM rp_denied SETTINGS distinct_overflow_mode = 'break') TO ALL;
CREATE ROW POLICY rp_p ON rp_inner_scalar
    USING NOT has((SELECT groupArray(id) FROM (SELECT DISTINCT id FROM rp_denied SETTINGS distinct_overflow_mode = 'break')), id) TO ALL;
CREATE ROW POLICY rp_p ON rp_definer USING id NOT IN (SELECT id FROM rp_dv_definer) TO ALL;
CREATE ROW POLICY rp_p ON rp_invoker USING id NOT IN (SELECT id FROM rp_dv_invoker) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_set USING id NOT IN (SELECT id FROM rp_denied) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_distinct USING id NOT IN (SELECT DISTINCT id FROM rp_denied) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_read USING id NOT IN (SELECT 2) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_read_policy USING id NOT IN (SELECT number + 2 FROM numbers(4)) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_in_table USING id NOT IN rp_denied_view TO ALL;
CREATE ROW POLICY rp_p ON rp_read USING id NOT IN (SELECT number + 2 FROM numbers(4)) TO ALL;
CREATE ROW POLICY rp_p ON rp_pr USING id NOT IN (SELECT id FROM rp_denied_mt) TO ALL;
CREATE ROW POLICY rp_p ON rp_pr_nested USING id NOT IN (SELECT id FROM rp_denied_mt SETTINGS enable_parallel_replicas = 1) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_scalar_inv USING NOT has((SELECT groupArray(id) FROM rp_dv_invoker), id) TO ALL;
CREATE ROW POLICY rp_p ON rp_view_scalar_def USING NOT has((SELECT groupArray(id) FROM rp_dv_definer), id) TO ALL;
-- A replica that filters these `MergeTree` tables itself looks up an unqualified name in its own current database.
CREATE ROW POLICY rp_p ON rp_proj USING id NOT IN (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.rp_denied) TO ALL;
CREATE ROW POLICY rp_p ON rp_proj_scalar USING NOT has((SELECT groupArray(id) FROM (SELECT DISTINCT id FROM {CLICKHOUSE_DATABASE:Identifier}.rp_denied)), id) TO ALL;
CREATE ROW POLICY rp_p ON rp_proj_lambda USING NOT arrayExists(x -> x IN (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.rp_denied), [id]) TO ALL;
CREATE ROW POLICY rp_p ON rp_proj_lambda_const USING NOT arrayExists(x -> x IN (SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.rp_denied), [2]) TO ALL;
CREATE ROW POLICY rp_p ON rp_in_table USING id NOT IN rp_denied TO ALL;
CREATE ROW POLICY rp_p ON rp_alias USING NOT hidden TO ALL;
CREATE ROW POLICY rp_p ON rp_alias_qualified USING NOT rp_alias_qualified.hidden TO ALL;
CREATE ROW POLICY rp_p ON rp_alias_quoted USING NOT `a.v` TO ALL;
CREATE ROW POLICY rp_p ON rp_transfer USING id NOT IN (SELECT id FROM rp_denied_dist WHERE id GLOBAL IN (SELECT id FROM rp_filter)) TO ALL;
CREATE ROW POLICY rp_p ON rp_hint USING indexHint(id NOT IN (SELECT id FROM rp_denied)) AND id NOT IN (SELECT id FROM rp_denied) TO ALL;

SELECT '-- the policies are in effect';
SELECT groupArray(id) FROM (SELECT id FROM rp_set ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_distinct ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_group ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_sort ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_join ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_nested ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_allow ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_scalar ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_definer ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_invoker ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_merge_set ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_view_set ORDER BY id) SETTINGS analyzer_inline_views = 1;
SELECT groupArray(id) FROM (SELECT id FROM rp_view_in_table ORDER BY id) SETTINGS analyzer_inline_views = 1;
SELECT groupArray(id) FROM (SELECT id FROM rp_read ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_pr ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_pr_nested ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_view_scalar_inv ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_view_scalar_def ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_proj ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_proj_scalar ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_proj_lambda ORDER BY id);
SELECT count() FROM rp_proj_lambda_const;
SELECT groupArray(id) FROM (SELECT id FROM rp_in_table ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_alias ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_alias_qualified ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_alias_quoted ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_transfer ORDER BY id);
SELECT groupArray(id) FROM (SELECT id FROM rp_hint ORDER BY id);

SELECT '-- the set of NOT IN';
SELECT id FROM rp_set ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_set ORDER BY id SETTINGS max_threads = 1, max_bytes_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_in_table ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_alias ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_alias_qualified ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_alias_quoted ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_hint ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- operators in the subquery';
SELECT id FROM rp_distinct ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_group ORDER BY id SETTINGS max_threads = 1, max_rows_to_group_by = 1, group_by_overflow_mode = 'break'; -- { serverError TOO_MANY_ROWS }
SELECT id FROM rp_group ORDER BY id SETTINGS max_threads = 1, max_rows_to_group_by = 1, group_by_overflow_mode = 'any'; -- { serverError TOO_MANY_ROWS }
SELECT id FROM rp_sort ORDER BY id SETTINGS max_threads = 1, max_rows_to_sort = 1, sort_overflow_mode = 'break'; -- { serverError TOO_MANY_ROWS_OR_BYTES }
SELECT id FROM rp_join ORDER BY id SETTINGS max_threads = 1, join_algorithm = 'hash', max_rows_in_join = 1, join_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_nested ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- a read limit';
-- With one row per block the source stops at the limit.
SELECT id FROM rp_read ORDER BY id SETTINGS max_threads = 1, max_block_size = 1, max_rows_to_read = 2, read_overflow_mode = 'break'; -- { serverError TOO_MANY_ROWS }

SELECT '-- a transfer limit';
-- Without a policy the same settings send only a part of `rp_filter` to the shard.
SELECT count() < 4 FROM rp_denied_dist WHERE id GLOBAL IN (SELECT id FROM rp_filter)
    SETTINGS max_threads = 1, max_block_size = 1, min_external_table_block_size_rows = 1, min_external_table_block_size_bytes = 1,
    prefer_localhost_replica = 0, max_rows_to_transfer = 1, transfer_overflow_mode = 'break';
SELECT id FROM rp_transfer ORDER BY id
    SETTINGS max_threads = 1, max_block_size = 1, min_external_table_block_size_rows = 1, min_external_table_block_size_bytes = 1,
    prefer_localhost_replica = 0, max_rows_to_transfer = 1, transfer_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- parallel replicas reading a slice of the table';
-- Without a policy the same settings read only a slice of `rp_denied_mt`.
SELECT length(groupArray(id)) < 4 FROM rp_denied_mt
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', parallel_replicas_count = 2, parallel_replica_offset = 1;
SELECT groupArray(id) FROM (SELECT id FROM rp_pr ORDER BY id)
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', parallel_replicas_count = 2, parallel_replica_offset = 1;
SELECT length(groupArray(id)) < 4 FROM (SELECT id FROM rp_denied_mt SETTINGS enable_parallel_replicas = 1)
    SETTINGS max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', parallel_replicas_count = 2, parallel_replica_offset = 1;
SELECT groupArray(id) FROM (SELECT id FROM rp_pr_nested ORDER BY id)
    SETTINGS max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key', parallel_replicas_count = 2, parallel_replica_offset = 1;

SELECT '-- a set shared with additional_table_filters';
SELECT id FROM rp_set ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break',
    additional_table_filters = {'rp_set': 'id NOT IN (SELECT id FROM rp_denied) OR id < 100'}; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- the reader still gets partial results where no policy is involved';
SELECT count() > 3 FROM rp_plain WHERE id NOT IN (SELECT id FROM rp_denied) SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break';
SELECT count() < 4 FROM (SELECT DISTINCT id FROM rp_denied) SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break';

SELECT '-- a literal policy';
SELECT groupArray(id) FROM (SELECT id FROM rp_literal ORDER BY id) SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break';

SELECT '-- additional_table_filters on a table the policy reads';
SELECT groupArray(id) FROM (SELECT id FROM rp_set ORDER BY id) SETTINGS additional_table_filters = {'rp_denied': '0'};
SELECT count() FROM rp_denied SETTINGS additional_table_filters = {'rp_denied': '0'};
SELECT groupArray(id) FROM (SELECT id FROM rp_set ORDER BY id) SETTINGS additional_table_filters = {'rp_set': 'id > 1'};
SELECT groupArray(id) FROM (SELECT id FROM rp_allow WHERE id IN (SELECT id FROM rp_allowed) ORDER BY id)
    SETTINGS additional_table_filters = {'rp_allowed': 'id != 6'};
SELECT groupArray(id) FROM (SELECT id FROM rp_set WHERE id NOT IN (SELECT id FROM rp_denied) OR id < 100 ORDER BY id)
    SETTINGS additional_table_filters = {'rp_denied': '0'};

SELECT '-- scalar subqueries of the policy';
SELECT id FROM rp_scalar ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id, (SELECT groupArray(id) FROM (SELECT DISTINCT id FROM rp_denied)) AS r FROM rp_scalar ORDER BY id
    SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT groupArray(id) FROM (SELECT id FROM rp_scalar ORDER BY id) SETTINGS additional_table_filters = {'rp_denied': '0'};

SELECT '-- an overflow mode written in the policy';
SELECT id FROM rp_inner ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_inner_scalar ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT groupArray(id) FROM (SELECT id FROM rp_inner ORDER BY id);

SELECT '-- views read by the policy';
SELECT id FROM rp_definer ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_invoker ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
-- The query has the same scalar subquery as the policy, and with its own settings the view stops early.
SELECT id, (SELECT groupArray(id) FROM rp_dv_invoker) AS r FROM rp_view_scalar_inv ORDER BY id
    SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id, (SELECT groupArray(id) FROM rp_dv_definer) AS r FROM rp_view_scalar_def ORDER BY id
    SETTINGS max_threads = 1, max_rows_in_distinct = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT '-- Merge';
SELECT id FROM rp_merge_set ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_merge_distinct ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT groupArray(id) FROM (SELECT id FROM rp_merge_set ORDER BY id) SETTINGS additional_table_filters = {'rp_denied': '0'};

SELECT '-- a policy on an inlined view';
SELECT id FROM rp_view_set ORDER BY id SETTINGS analyzer_inline_views = 1, max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_view_distinct ORDER BY id
    SETTINGS analyzer_inline_views = 1, max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT id FROM rp_view_set ORDER BY id SETTINGS analyzer_inline_views = 0, max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- A read limit of the reader stops the read of the view body, with 6 allowed rows, but not the read of the policy.
SELECT count() < 6 FROM rp_view_read SETTINGS analyzer_inline_views = 1, max_threads = 1, max_block_size = 1, max_rows_to_read = 3, read_overflow_mode = 'break';
SELECT count() < 6 FROM rp_view_read SETTINGS analyzer_inline_views = 0, max_threads = 1, max_block_size = 1, max_rows_to_read = 3, read_overflow_mode = 'break';
SELECT id FROM rp_view_read_policy SETTINGS analyzer_inline_views = 1, max_threads = 1, max_block_size = 1, max_rows_to_read = 2, read_overflow_mode = 'break'; -- { serverError TOO_MANY_ROWS }
SELECT id FROM rp_view_in_table SETTINGS analyzer_inline_views = 1, max_threads = 1, max_block_size = 1, max_rows_to_read = 2, read_overflow_mode = 'break'; -- { serverError TOO_MANY_ROWS }

SELECT '-- mergeTreeProjection';
SELECT id FROM mergeTreeProjection(currentDatabase(), 'rp_proj', 'by_payload') WHERE id NOT IN (SELECT id FROM rp_denied) ORDER BY id
    SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError ACCESS_DENIED }
SELECT id FROM mergeTreeProjection(currentDatabase(), 'rp_proj', 'by_payload') ORDER BY id; -- { serverError ACCESS_DENIED }
SELECT id FROM mergeTreeProjection(currentDatabase(), 'rp_proj_scalar', 'by_payload') ORDER BY id
    SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT groupArray(id) FROM (SELECT id FROM mergeTreeProjection(currentDatabase(), 'rp_proj_scalar', 'by_payload') ORDER BY id);
SELECT id FROM mergeTreeProjection(currentDatabase(), 'rp_proj_lambda', 'by_payload') ORDER BY id; -- { serverError ACCESS_DENIED }
SELECT count() FROM mergeTreeProjection(currentDatabase(), 'rp_proj_lambda_const', 'by_payload'); -- { serverError ACCESS_DENIED }

DROP ROW POLICY rp_p ON rp_set, rp_distinct, rp_group, rp_sort, rp_join, rp_nested, rp_literal, rp_allow, rp_scalar,
    rp_inner, rp_inner_scalar, rp_definer, rp_invoker, rp_view_set, rp_view_distinct, rp_view_read, rp_view_read_policy, rp_view_in_table, rp_read, rp_pr, rp_pr_nested,
    rp_view_scalar_inv, rp_view_scalar_def, rp_proj, rp_proj_scalar, rp_proj_lambda, rp_proj_lambda_const, rp_in_table, rp_alias, rp_alias_qualified, rp_alias_quoted, rp_transfer, rp_hint;

DROP VIEW rp_view_set;
DROP VIEW rp_view_distinct;
DROP VIEW rp_view_read;
DROP VIEW rp_view_read_policy;
DROP VIEW rp_view_in_table;
DROP VIEW rp_denied_view;
DROP VIEW rp_dv_definer;
DROP VIEW rp_dv_invoker;
DROP TABLE rp_merge_set;
DROP TABLE rp_merge_distinct;
DROP TABLE rp_alias;
DROP TABLE rp_alias_qualified;
DROP TABLE rp_alias_quoted;
DROP TABLE rp_denied;
DROP TABLE rp_denied2;
DROP TABLE rp_allowed;
DROP TABLE rp_plain;
DROP TABLE rp_set;
DROP TABLE rp_distinct;
DROP TABLE rp_group;
DROP TABLE rp_sort;
DROP TABLE rp_join;
DROP TABLE rp_nested;
DROP TABLE rp_literal;
DROP TABLE rp_allow;
DROP TABLE rp_scalar;
DROP TABLE rp_inner;
DROP TABLE rp_inner_scalar;
DROP TABLE rp_definer;
DROP TABLE rp_invoker;
DROP TABLE rp_base;
DROP TABLE rp_read;
DROP TABLE rp_denied_dist;
DROP TABLE rp_denied_mt;
DROP TABLE rp_pr;
DROP TABLE rp_pr_nested;
DROP TABLE rp_view_scalar_inv;
DROP TABLE rp_view_scalar_def;
DROP TABLE rp_proj;
DROP TABLE rp_proj_scalar;
DROP TABLE rp_proj_lambda;
DROP TABLE rp_proj_lambda_const;
DROP TABLE rp_in_table;
DROP TABLE rp_filter;
DROP TABLE rp_transfer;
DROP TABLE rp_hint;
