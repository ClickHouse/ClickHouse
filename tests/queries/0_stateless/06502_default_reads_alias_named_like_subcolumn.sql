-- In a DEFAULT the name of an ALIAS column means that column, also if a stored column has a subcolumn with this name.
-- Every such ALIAS has a twin with an ordinary name and the same expression, and every default has a twin over the twin ALIAS.
-- The queries print both, and they must be equal.

DROP TABLE IF EXISTS t_old;
DROP TABLE IF EXISTS t_only_column;
DROP TABLE IF EXISTS t_keys;
DROP TABLE IF EXISTS t_horizontal;
DROP TABLE IF EXISTS t_vertical;
DROP TABLE IF EXISTS t_mutation;
DROP TABLE IF EXISTS t_insert;
DROP TABLE IF EXISTS t_memory;
DROP TABLE IF EXISTS t_json;
DROP TABLE IF EXISTS t_own_alias;
DROP TABLE IF EXISTS t_bound_by_lambda;
DROP TABLE IF EXISTS t_bound_by_alias;
DROP TABLE IF EXISTS t_scopes;
DROP TABLE IF EXISTS t_omitted;
DROP TABLE IF EXISTS t_stored;
DROP TABLE IF EXISTS t_callable;
DROP TABLE IF EXISTS t_bound_reads;
DROP TABLE IF EXISTS t_stateful;
DROP TABLE IF EXISTS t_lazy;

SELECT '-- a wide and a compact part without the columns';
CREATE TABLE t_old (id UInt64, public UInt64, tup Tuple(p UInt64, s String), arr Array(UInt64), n Nullable(UInt64), m Map(String, UInt64), j JSON)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_old;
INSERT INTO t_old VALUES (1, 11, (777, 'field'), [1, 2, 3], 5, {'x': 1, 'y': 2}, '{"a": 777}');
ALTER TABLE t_old MODIFY SETTING min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_old VALUES (2, 11, (777, 'field'), [1, 2, 3], 5, {'x': 1, 'y': 2}, '{"a": 777}');
SELECT name, part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_old' AND active ORDER BY name;

ALTER TABLE t_old
    ADD COLUMN `tup.p` UInt64 ALIAS public, ADD COLUMN twin_p UInt64 ALIAS public,
    ADD COLUMN `tup.s` String ALIAS toString(public), ADD COLUMN twin_s String ALIAS toString(public),
    ADD COLUMN `arr.size0` UInt64 ALIAS length(arr) + 10, ADD COLUMN twin_size UInt64 ALIAS length(arr) + 10,
    ADD COLUMN `n.null` UInt8 ALIAS isNull(n) + 10, ADD COLUMN twin_null UInt8 ALIAS isNull(n) + 10,
    ADD COLUMN `m.keys` Array(String) ALIAS arrayReverse(mapKeys(m)), ADD COLUMN twin_keys Array(String) ALIAS arrayReverse(mapKeys(m)),
    ADD COLUMN `j.a` UInt64 ALIAS public;
ALTER TABLE t_old
    ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_unquoted UInt64 DEFAULT tup.p, ADD COLUMN p_twin UInt64 DEFAULT twin_p,
    ADD COLUMN s_quoted String DEFAULT `tup.s`, ADD COLUMN s_unquoted String DEFAULT tup.s, ADD COLUMN s_twin String DEFAULT twin_s,
    ADD COLUMN size_quoted UInt64 DEFAULT `arr.size0`, ADD COLUMN size_twin UInt64 DEFAULT twin_size,
    ADD COLUMN null_quoted UInt8 DEFAULT `n.null`, ADD COLUMN null_twin UInt8 DEFAULT twin_null,
    ADD COLUMN keys_quoted Array(String) DEFAULT `m.keys`, ADD COLUMN keys_twin Array(String) DEFAULT twin_keys,
    ADD COLUMN j_quoted UInt64 DEFAULT `j.a`, ADD COLUMN j_unquoted UInt64 DEFAULT j.a;

-- Each default is read alone: another column would bring the inputs of the ALIAS.
SELECT 'tuple', (SELECT groupArray(p_quoted) FROM t_old), (SELECT groupArray(p_unquoted) FROM t_old), (SELECT groupArray(p_twin) FROM t_old);
SELECT 'tuple, String', (SELECT groupArray(s_quoted) FROM t_old), (SELECT groupArray(s_unquoted) FROM t_old), (SELECT groupArray(s_twin) FROM t_old);
SELECT 'array size', (SELECT groupArray(size_quoted) FROM t_old), (SELECT groupArray(size_twin) FROM t_old);
SELECT 'null map', (SELECT groupArray(null_quoted) FROM t_old), (SELECT groupArray(null_twin) FROM t_old);
SELECT 'map keys', (SELECT groupArray(keys_quoted) FROM t_old), (SELECT groupArray(keys_twin) FROM t_old);
SELECT 'JSON path', (SELECT groupArray(j_quoted) FROM t_old), (SELECT groupArray(j_unquoted) FROM t_old), (SELECT groupArray(p_twin) FROM t_old);
SELECT 'with the stored columns', p_quoted, p_unquoted, p_twin, size_quoted, size_twin, keys_quoted, keys_twin, tup, arr, m FROM t_old ORDER BY id;
SELECT 'PREWHERE on the tuple', p_quoted, p_unquoted, p_twin FROM t_old PREWHERE tupleElement(tup, 'p') = 777 ORDER BY id;
SELECT 'PREWHERE on the ALIAS', p_quoted, p_unquoted, p_twin FROM t_old PREWHERE `tup.p` = 11 ORDER BY id;
SELECT 'PREWHERE on the twin', p_quoted, p_unquoted, p_twin FROM t_old PREWHERE twin_p = 11 ORDER BY id;

SELECT '-- an ALIAS column without such a subcolumn: the part stores no other column, so it is read to know the number of rows';
CREATE TABLE t_only_column (a UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_only_column VALUES (7), (9);
ALTER TABLE t_only_column ADD COLUMN one UInt8 DEFAULT 1, ADD COLUMN b UInt64 DEFAULT a + 1;
ALTER TABLE t_only_column MODIFY COLUMN a UInt64 ALIAS 100;
SELECT arraySort(groupArray(b)) FROM t_only_column;
SELECT arraySort(groupArray(b)) FROM t_only_column PREWHERE one = 1;

SELECT '-- the stored subcolumn is read for the keys of the table';
CREATE TABLE t_keys (id UInt64, public UInt64, tup Tuple(p UInt64))
ENGINE = ReplacingMergeTree ORDER BY (tup.p, id) SAMPLE BY tup.p SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_keys;
INSERT INTO t_keys VALUES (1, 11, tuple(777));
ALTER TABLE t_keys ADD COLUMN `tup.p` UInt64 ALIAS public, ADD COLUMN twin_p UInt64 ALIAS public;
ALTER TABLE t_keys ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_unquoted UInt64 DEFAULT tup.p, ADD COLUMN p_twin UInt64 DEFAULT twin_p;
SELECT 'FINAL', (SELECT p_quoted FROM t_keys FINAL), (SELECT p_unquoted FROM t_keys FINAL), (SELECT p_twin FROM t_keys FINAL);
SELECT 'SAMPLE', (SELECT p_quoted FROM t_keys SAMPLE 1/2), (SELECT p_unquoted FROM t_keys SAMPLE 1/2), (SELECT p_twin FROM t_keys SAMPLE 1/2);

SELECT '-- merges store the value of the ALIAS';
CREATE TABLE t_horizontal (id UInt64, public UInt64, tup Tuple(p UInt64), m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 0;
INSERT INTO t_horizontal VALUES (1, 11, tuple(777), {'x': 1, 'y': 2});
ALTER TABLE t_horizontal
    ADD COLUMN `tup.p` UInt64 ALIAS public, ADD COLUMN twin_p UInt64 ALIAS public,
    ADD COLUMN `m.keys` Array(String) ALIAS arrayReverse(mapKeys(m)), ADD COLUMN twin_keys Array(String) ALIAS arrayReverse(mapKeys(m));
ALTER TABLE t_horizontal
    ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_unquoted UInt64 DEFAULT tup.p, ADD COLUMN p_twin UInt64 DEFAULT twin_p,
    ADD COLUMN keys_quoted Array(String) DEFAULT `m.keys`, ADD COLUMN keys_twin Array(String) DEFAULT twin_keys;
OPTIMIZE TABLE t_horizontal FINAL;
SELECT 'horizontal', p_quoted, p_unquoted, p_twin, keys_quoted, keys_twin FROM t_horizontal;

CREATE TABLE t_vertical (id UInt64, public UInt64, tup Tuple(p UInt64), m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, enable_vertical_merge_algorithm = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0, vertical_merge_algorithm_min_columns_to_activate = 1;
SYSTEM STOP MERGES t_vertical;
INSERT INTO t_vertical VALUES (1, 11, tuple(777), {'x': 1, 'y': 2});
INSERT INTO t_vertical VALUES (2, 12, tuple(778), {'z': 3});
ALTER TABLE t_vertical
    ADD COLUMN `tup.p` UInt64 ALIAS public, ADD COLUMN twin_p UInt64 ALIAS public,
    ADD COLUMN `m.keys` Array(String) ALIAS arrayReverse(mapKeys(m)), ADD COLUMN twin_keys Array(String) ALIAS arrayReverse(mapKeys(m));
ALTER TABLE t_vertical
    ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_unquoted UInt64 DEFAULT tup.p, ADD COLUMN p_twin UInt64 DEFAULT twin_p,
    ADD COLUMN keys_quoted Array(String) DEFAULT `m.keys`, ADD COLUMN keys_twin Array(String) DEFAULT twin_keys;
SYSTEM START MERGES t_vertical;
OPTIMIZE TABLE t_vertical FINAL;
SELECT 'vertical', p_quoted, p_unquoted, p_twin, keys_quoted, keys_twin FROM t_vertical ORDER BY id;
SYSTEM FLUSH LOGS part_log;
SELECT DISTINCT table, merge_algorithm FROM system.part_log
WHERE event_date >= yesterday() AND database = currentDatabase() AND table IN ('t_horizontal', 't_vertical') AND event_type = 'MergeParts' AND error = 0
ORDER BY table;

SELECT '-- mutations store the value of the ALIAS';
CREATE TABLE t_mutation (id UInt64, public UInt64, tup Tuple(p UInt64), e_quoted UInt64, e_unquoted UInt64, e_twin UInt64)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_mutation VALUES (1, 11, tuple(777), 0, 0, 0);
ALTER TABLE t_mutation ADD COLUMN `tup.p` UInt64 ALIAS public, ADD COLUMN twin_p UInt64 ALIAS public;
ALTER TABLE t_mutation ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_unquoted UInt64 DEFAULT tup.p, ADD COLUMN p_twin UInt64 DEFAULT twin_p;
SYSTEM STOP MERGES t_mutation;
ALTER TABLE t_mutation UPDATE e_quoted = p_quoted, e_unquoted = p_unquoted, e_twin = p_twin WHERE 1 SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT 'on fly', e_quoted, e_unquoted, e_twin FROM t_mutation SETTINGS apply_mutations_on_fly = 1;
SYSTEM START MERGES t_mutation;
ALTER TABLE t_mutation UPDATE public = 12 WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'stored', e_quoted, e_unquoted, e_twin FROM t_mutation;

SELECT '-- INSERT';
CREATE TABLE t_insert
(
    id UInt64, public UInt64, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS public, twin_p UInt64 ALIAS public,
    d_quoted UInt64 DEFAULT `tup.p`, d_unquoted UInt64 DEFAULT tup.p, d_twin UInt64 DEFAULT twin_p,
    m_quoted UInt64 MATERIALIZED `tup.p`, m_unquoted UInt64 MATERIALIZED tup.p, m_twin UInt64 MATERIALIZED twin_p
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_insert (id, public, tup) VALUES (1, 11, tuple(777));
INSERT INTO t_insert (id, public, tup) SELECT 2, 11, tuple(777);
SET prefer_column_name_to_alias = 1;
INSERT INTO t_insert (id, public, tup) VALUES (3, 11, tuple(777));
INSERT INTO t_insert (id, public, tup) SELECT 4, 11, tuple(777);
SET prefer_column_name_to_alias = 0;
SELECT id, d_quoted, d_unquoted, d_twin, m_quoted, m_unquoted, m_twin FROM t_insert ORDER BY id;

CREATE TABLE t_memory (public UInt64, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS public, twin_p UInt64 ALIAS public,
    d_quoted UInt64 DEFAULT `tup.p`, d_unquoted UInt64 DEFAULT tup.p, d_twin UInt64 DEFAULT twin_p) ENGINE = Memory;
INSERT INTO t_memory (public, tup) VALUES (11, tuple(777));
SELECT 'Memory', d_quoted, d_unquoted, d_twin FROM t_memory;

CREATE TABLE t_json (public UInt64, j JSON, `j.a` UInt64 DEFAULT public, d_quoted UInt64 DEFAULT `j.a`, d_unquoted UInt64 DEFAULT j.a) ENGINE = MergeTree ORDER BY public;
INSERT INTO t_json (public, j) VALUES (11, '{"a": 777}');
SELECT 'an omitted stored column', d_quoted, d_unquoted, `j.a` FROM t_json;

SELECT '-- `prefer_column_name_to_alias` works as before if no default reads such a name';
CREATE TABLE t_own_alias (id UInt64, x UInt64, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS x, arr Array(UInt64), `arr.size0` UInt64, c UInt64 DEFAULT (1 AS x) + x, d UInt64 DEFAULT x,
    e UInt64 DEFAULT arraySum(tup -> tup.p, [tup]), f UInt64 DEFAULT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]))
ENGINE = Memory;
INSERT INTO t_own_alias (id, x, tup, arr, `arr.size0`) SETTINGS prefer_column_name_to_alias = 1 VALUES (1, 11, tuple(777), [1, 2], 5);
SELECT id, c, d, e, f FROM t_own_alias;

SELECT '-- a name that the expression itself binds still wins over the column, as in a SELECT';
CREATE TABLE t_bound_by_lambda (public UInt64, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS public, d UInt64 DEFAULT arraySum(tup -> tup.p, [tup]))
ENGINE = MergeTree ORDER BY public;
INSERT INTO t_bound_by_lambda (public, tup) VALUES (11, tuple(777));
SELECT 'lambda', d, arraySum(tup -> tup.p, [tup]) FROM t_bound_by_lambda;
-- This ALIAS throws, so the rows show that it is not calculated for the name of the expression.
CREATE TABLE t_bound_by_alias (id UInt64, s String, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS toUInt64(s)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_bound_by_alias (id, s, tup) VALUES (1, 'a', tuple(777));
ALTER TABLE t_bound_by_alias
    ADD COLUMN d UInt64 DEFAULT ((20, 30)::Tuple(p UInt64, q UInt64) AS tup).2 + tup.p,
    ADD COLUMN d_lambda UInt64 DEFAULT arraySum(v -> (tuple(v)::Tuple(p UInt64) AS tup).p + tup.p, [id]);
INSERT INTO t_bound_by_alias (id, s, tup) VALUES (2, 'a', tuple(777));
SELECT 'alias', id, d, ((20, 30)::Tuple(p UInt64, q UInt64) AS tup).2 + tup.p FROM t_bound_by_alias ORDER BY id;
SELECT 'alias in a lambda', id, d_lambda FROM t_bound_by_alias ORDER BY id;

SELECT '-- an alias binds its name only in its lambda, and not in its own expression';
CREATE TABLE t_scopes (id UInt64, public UInt64, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS public, twin_p UInt64 ALIAS public)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_scopes;
INSERT INTO t_scopes (id, public, tup) VALUES (1, 11, tuple(777));
ALTER TABLE t_scopes
    ADD COLUMN p_outside UInt64 DEFAULT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]) + `tup.p`,
    ADD COLUMN twin_outside UInt64 DEFAULT arraySum(v -> (v + 1 AS twin_p) + twin_p, [id]) + twin_p,
    ADD COLUMN p_own UInt64 DEFAULT arraySum(v -> (tup.p + v AS `tup.p`), [id]),
    ADD COLUMN twin_own UInt64 DEFAULT arraySum(v -> (twin_p + v AS twin_p), [id]),
    ADD COLUMN p_prefix UInt64 DEFAULT arraySum(v -> (tup.p + v AS tup), [id]),
    ADD COLUMN p_whole UInt64 DEFAULT (`tup.p` + 1 AS `tup.p`),
    ADD COLUMN twin_whole UInt64 DEFAULT (twin_p + 1 AS twin_p);
SELECT 'old part', 'outside', (SELECT p_outside FROM t_scopes), (SELECT twin_outside FROM t_scopes),
    (SELECT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]) + `tup.p` FROM t_scopes);
SELECT 'old part', 'own', (SELECT p_own FROM t_scopes), (SELECT twin_own FROM t_scopes), (SELECT p_prefix FROM t_scopes),
    (SELECT arraySum(v -> (tup.p + v AS `tup.p`), [id]) FROM t_scopes);
SELECT 'old part', 'whole', (SELECT p_whole FROM t_scopes), (SELECT twin_whole FROM t_scopes), (SELECT (`tup.p` + 1 AS `tup.p`) FROM t_scopes);
INSERT INTO t_scopes (id, public, tup) SELECT 2, 11, tuple(777);
SELECT 'INSERT', p_outside, twin_outside, p_own, twin_own, p_prefix, p_whole, twin_whole FROM t_scopes WHERE id = 2;

-- `public` is supplied in the first row only.
CREATE TABLE t_omitted
(
    id UInt64, public UInt64 DEFAULT 11, tup Tuple(p UInt64), `tup.p` UInt64 ALIAS public, twin_p UInt64 ALIAS public,
    p_outside UInt64 DEFAULT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]) + `tup.p`,
    twin_outside UInt64 DEFAULT arraySum(v -> (v + 1 AS twin_p) + twin_p, [id]) + twin_p
)
ENGINE = Memory;
INSERT INTO t_omitted SETTINGS input_format_defaults_for_omitted_fields = 1 FORMAT JSONEachRow
{"id": 1, "public": 22, "tup": {"p": 777}}
{"id": 2, "tup": {"p": 777}}

SELECT 'omitted in a row', id, public, p_outside, twin_outside FROM t_omitted ORDER BY id;

-- The unquoted name does not refer to the alias.
CREATE TABLE t_stored (id UInt64, `tup.p` UInt64) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_stored;
INSERT INTO t_stored VALUES (1, 11);
ALTER TABLE t_stored ADD COLUMN d UInt64 DEFAULT (id AS `tup.p`) + tup.p, ADD COLUMN d_lambda UInt64 DEFAULT arraySum(v -> (v AS `tup.p`) + tup.p, [id]);
INSERT INTO t_stored (id, `tup.p`) VALUES (2, 11);
SELECT 'a stored column', id, d, d_lambda, (id AS `tup.p`) + tup.p FROM t_stored ORDER BY id;

SELECT '-- an alias of a lambda binds only the name of a function';
CREATE TABLE t_callable (id UInt64, public UInt64, tup Tuple(p UInt64), s Tuple(t Tuple(p UInt64)), `tup.p` UInt64 ALIAS public)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP MERGES t_callable;
INSERT INTO t_callable (id, public, tup) VALUES (1, 11, tuple(777));
ALTER TABLE t_callable
    ADD COLUMN d_outer UInt64 DEFAULT arraySum((x -> x + 1) AS tup, [id]) + tup.p,
    ADD COLUMN d_inner UInt64 DEFAULT arraySum(v -> arraySum((x -> x + 1) AS tup, [v]) + tup.p, [id]),
    ADD COLUMN d_name UInt64 DEFAULT arraySum((x -> x + 1) AS f, [id]) + arraySum(f AS tup, [id]) + tup.p,
    ADD COLUMN d_both UInt64 DEFAULT arraySum(v -> arraySum((x -> x + 1) AS tup, [v]) + (tuple(v)::Tuple(p UInt64) AS tup).p + tup.p, [id]),
    -- `f`, `g` and `s.t` are the names of a lambda and of a value, so `tup` is a value.
    ADD COLUMN d_value UInt64 DEFAULT arraySum(v -> arraySum((x -> x + 1) AS f, [v]) + (tuple(20)::Tuple(p UInt64) AS f).p + (f AS tup).p + tup.p, [id]),
    ADD COLUMN d_chain UInt64 DEFAULT (tuple(20)::Tuple(p UInt64) AS g).p + arraySum(v -> arraySum((x -> x + 1) AS g, [v]) + (f AS tup).p + (g AS f).p + tup.p, [id]),
    ADD COLUMN d_subcolumn UInt64 DEFAULT arraySum(v -> arraySum((x -> x + 1) AS `s.t`, [v]) + (s.t AS tup).p + tup.p, [id]);
SELECT 'old part', (SELECT d_outer FROM t_callable), (SELECT d_inner FROM t_callable), (SELECT d_name FROM t_callable), (SELECT d_both FROM t_callable),
    (SELECT d_value FROM t_callable), (SELECT d_chain FROM t_callable), (SELECT d_subcolumn FROM t_callable);
INSERT INTO t_callable (id, public, tup) SELECT 2, 11, tuple(777);
SELECT 'INSERT', d_outer, d_inner, d_name, d_both, d_value, d_chain, d_subcolumn FROM t_callable WHERE id = 2;
SELECT 'SELECT',
    (SELECT arraySum((x -> x + 1) AS tup, [id]) + tup.p FROM t_callable WHERE id = 2),
    (SELECT arraySum(v -> arraySum((x -> x + 1) AS tup, [v]) + tup.p, [id]) FROM t_callable WHERE id = 2),
    (SELECT arraySum((x -> x + 1) AS f, [id]) + arraySum(f AS tup, [id]) + tup.p FROM t_callable WHERE id = 2),
    (SELECT arraySum(v -> arraySum((x -> x + 1) AS tup, [v]) + (tuple(v)::Tuple(p UInt64) AS tup).p + tup.p, [id]) FROM t_callable WHERE id = 2),
    (SELECT arraySum(v -> arraySum((x -> x + 1) AS f, [v]) + (tuple(20)::Tuple(p UInt64) AS f).p + (f AS tup).p + tup.p, [id]) FROM t_callable WHERE id = 2),
    (SELECT (tuple(20)::Tuple(p UInt64) AS g).p + arraySum(v -> arraySum((x -> x + 1) AS g, [v]) + (f AS tup).p + (g AS f).p + tup.p, [id]) FROM t_callable WHERE id = 2),
    (SELECT arraySum(v -> arraySum((x -> x + 1) AS `s.t`, [v]) + (s.t AS tup).p + tup.p, [id]) FROM t_callable WHERE id = 2);

SELECT '-- the inputs of an ALIAS are not read for a name that the expression itself binds';
CREATE TABLE t_bound_reads (id UInt64, tup Tuple(p UInt64, q UInt64), s String, `tup.p` UInt64 ALIAS length(s), twin_p UInt64 ALIAS length(s), `tup.q` UInt64 EPHEMERAL length(s))
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_bound_reads (id, tup, s) SELECT number, (number, number), repeat('s', 1000) FROM numbers(1000);
ALTER TABLE t_bound_reads
    ADD COLUMN p_lambda UInt64 DEFAULT arraySum(tup -> tup.p, [tup]), ADD COLUMN twin_lambda UInt64 DEFAULT arraySum(twin_p -> twin_p, [id]),
    ADD COLUMN p_alias UInt64 DEFAULT ((20, 30)::Tuple(p UInt64, q UInt64) AS tup).2 + tup.p + id,
    ADD COLUMN p_inside UInt64 DEFAULT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]),
    ADD COLUMN twin_inside UInt64 DEFAULT arraySum(v -> (v + 1 AS twin_p) + twin_p, [id]),
    ADD COLUMN p_free UInt64 DEFAULT arraySum(tup -> tup.p, [tup]) + `tup.p`,
    ADD COLUMN e_lambda UInt64 DEFAULT arraySum(tup -> tup.q, [tup]);
SELECT sum(p_lambda) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(twin_lambda) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(p_alias) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(p_inside) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(twin_inside) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(e_lambda) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000;
SELECT sum(p_free) FROM t_bound_reads SETTINGS max_bytes_to_read = 100000; -- { serverError TOO_MANY_BYTES }
SELECT sum(p_free) FROM t_bound_reads;

SELECT '-- a filter is not moved to PREWHERE if a default depends on a stateful ALIAS';
CREATE TABLE t_stateful (id UInt64, tup Tuple(p UInt64, e UInt64), old UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_stateful SELECT number, (number, number), number FROM numbers(4);
ALTER TABLE t_stateful MODIFY COLUMN old UInt64 ALIAS rowNumberInAllBlocks();
ALTER TABLE t_stateful ADD COLUMN `tup.p` UInt64 ALIAS rowNumberInAllBlocks(), ADD COLUMN twin_p UInt64 ALIAS rowNumberInAllBlocks(), ADD COLUMN plain_p UInt64 ALIAS id,
    ADD COLUMN `tup.e` UInt64 EPHEMERAL rowNumberInAllBlocks();
ALTER TABLE t_stateful ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_twin UInt64 DEFAULT twin_p, ADD COLUMN p_plain UInt64 DEFAULT plain_p,
    ADD COLUMN p_lambda UInt64 DEFAULT arraySum(tup -> tup.p, [tup]), ADD COLUMN twin_lambda UInt64 DEFAULT arraySum(twin_p -> twin_p, [id]),
    ADD COLUMN p_alias UInt64 DEFAULT ((20, 30)::Tuple(p UInt64, q UInt64) AS tup).2 + tup.p,
    ADD COLUMN p_inside UInt64 DEFAULT arraySum(v -> (v + 1 AS `tup.p`) + `tup.p`, [id]),
    ADD COLUMN e_quoted UInt64 DEFAULT `tup.e`, ADD COLUMN old_copy UInt64 DEFAULT old;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET parallel_replicas_local_plan = 1; -- `EXPLAIN` shows the plan of the local replica
SELECT
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_quoted FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS quoted,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_twin FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS twin,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, e_quoted FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS ephemeral,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, old_copy FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS stored_before,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_plain FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS not_stateful,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_lambda FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS lambda,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, twin_lambda FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS lambda_twin,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_alias FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS alias,
    (SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT id, p_inside FROM t_stateful WHERE tupleElement(tup, 'p') > 1) WHERE explain ILIKE '%prewhere filter%') AS alias_inside;

SELECT '-- a column is not read a second time if its default depends on a non-deterministic ALIAS';
CREATE TABLE t_lazy (id UInt64, tup Tuple(p UInt64, e UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_lazy SELECT number, (number, number) FROM numbers(1000);
ALTER TABLE t_lazy ADD COLUMN `tup.p` UInt64 ALIAS rand64(), ADD COLUMN `tup.e` UInt64 EPHEMERAL rand64();
ALTER TABLE t_lazy ADD COLUMN p_quoted UInt64 DEFAULT `tup.p`, ADD COLUMN p_copy UInt64 DEFAULT p_quoted,
    ADD COLUMN e_quoted UInt64 DEFAULT `tup.e`, ADD COLUMN e_copy UInt64 DEFAULT e_quoted;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SET use_top_k_dynamic_filtering = 0; -- the filter reads its column separately
SELECT countIf(p_quoted = p_copy) FROM (SELECT id, p_quoted, p_copy FROM t_lazy ORDER BY p_copy LIMIT 5);
SELECT countIf(e_quoted = e_copy) FROM (SELECT id, e_quoted, e_copy FROM t_lazy ORDER BY e_copy LIMIT 5);
SELECT countIf(explain ILIKE '%lazily read columns:%id%') > 0 AS id_is_lazy, countIf(explain ILIKE '%lazily read columns:%quoted%') > 0 AS default_is_lazy
FROM (EXPLAIN actions = 1 SELECT id, p_quoted, p_copy FROM t_lazy ORDER BY p_copy LIMIT 5);
SELECT countIf(explain ILIKE '%lazily read columns:%id%') > 0 AS id_is_lazy, countIf(explain ILIKE '%lazily read columns:%quoted%') > 0 AS default_is_lazy
FROM (EXPLAIN actions = 1 SELECT id, e_quoted, e_copy FROM t_lazy ORDER BY e_copy LIMIT 5);

DROP TABLE t_old;
DROP TABLE t_only_column;
DROP TABLE t_keys;
DROP TABLE t_horizontal;
DROP TABLE t_vertical;
DROP TABLE t_mutation;
DROP TABLE t_insert;
DROP TABLE t_memory;
DROP TABLE t_json;
DROP TABLE t_own_alias;
DROP TABLE t_bound_by_lambda;
DROP TABLE t_bound_by_alias;
DROP TABLE t_scopes;
DROP TABLE t_omitted;
DROP TABLE t_stored;
DROP TABLE t_callable;
DROP TABLE t_bound_reads;
DROP TABLE t_stateful;
DROP TABLE t_lazy;
