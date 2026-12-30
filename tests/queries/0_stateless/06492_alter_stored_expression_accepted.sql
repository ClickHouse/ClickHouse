-- The rule is in `06492_alter_stored_expression_reads_another_column`. Here the `ALTER` is accepted, because each name keeps its meaning,
-- or because the same `ALTER` writes the expression again.

-- Decides which one an `INSERT` reads if a name can mean two columns.
SET analyzer_compatibility_prefer_alias_over_subcolumn = 0;

SELECT 'accepted: another type, or the definition is written again';

CREATE TABLE t_again (id UInt64, nw String, INDEX i length(toString(nw)) TYPE minmax, PROJECTION p (SELECT id, length(toString(nw)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_again DROP COLUMN nw, ADD COLUMN nw UInt64;
ALTER TABLE t_again DROP INDEX i, DROP PROJECTION p, DROP COLUMN nw, ADD COLUMN nw Nested(a String, b String),
    ADD INDEX i length(toString(nw)) TYPE minmax, ADD PROJECTION p (SELECT id, length(toString(nw)) AS x ORDER BY x);
CREATE TABLE t_modify_again (id UInt64, d Date, arr Array(String), `arr.size0` UInt64, c String TTL d + toIntervalDay(10000 + `arr.size0`), CONSTRAINT r CHECK `arr.size0` < 5)
ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000 + `arr.size0`);
ALTER TABLE t_modify_again DROP COLUMN `arr.size0`, MODIFY CONSTRAINT r CHECK arr.size0 < 6,
    MODIFY COLUMN c TTL d + toIntervalDay(20000 + arr.size0), MODIFY TTL d + toIntervalDay(20000 + arr.size0);
INSERT INTO t_modify_again VALUES (1, today(), ['a'], 'c');
SELECT id, arr, c FROM t_modify_again;

SELECT 'accepted: a later command of the same ALTER adds the column';

CREATE TABLE t_column_later (id UInt64, y String) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_column_later ADD COLUMN c String DEFAULT x, ADD COLUMN x String;
ALTER TABLE t_column_later MODIFY COLUMN c DEFAULT x2, ADD COLUMN x2 String;
ALTER TABLE t_column_later ADD COLUMN d String DEFAULT x3, RENAME COLUMN d TO e, RENAME COLUMN y TO x3;
INSERT INTO t_column_later (id, x2, x3) VALUES (1, 'x2', 'x3');
SELECT id, c, e FROM t_column_later;

SELECT 'accepted: the definition reads the whole Nested before and after';
ALTER TABLE t_again DROP COLUMN `nw.b`, ADD COLUMN `nw.c` Array(String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_again DROP COLUMN `nw.b`, ADD COLUMN `nw.c` Array(String), DROP INDEX i, DROP PROJECTION p, ADD INDEX i length(toString(nw)) TYPE minmax;
INSERT INTO t_again (id, `nw.a`, `nw.c`) VALUES (1, ['a'], ['c']);
SELECT * FROM t_again;
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_again' AND creation = 'Explicit';

CREATE TABLE t_nested_default (id UInt64, `nw.a` Array(String), b String DEFAULT toString(nw), z String DEFAULT '') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_nested_default RENAME COLUMN b TO bb, RENAME COLUMN `nw.a` TO `nw.c`;
ALTER TABLE t_nested_default MODIFY COLUMN z DEFAULT toString(nw);
ALTER TABLE t_nested_default ADD COLUMN m Nested(a String) DEFAULT nw;
ALTER TABLE t_nested_default ADD COLUMN k Nested(a String), MODIFY COLUMN `k.a` DEFAULT arrayMap(q -> q.1, nw);
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_nested_default' AND default_expression != '' ORDER BY name;

-- `DROP COLUMN n` leaves `n.b`, because another column stands between the members.
CREATE TABLE t_split_nested (id UInt64, `n.a` Array(String), z UInt8, `n.b` Array(String) DEFAULT arrayMap(q -> q.1, nw), `nw.a` Array(String)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_split_nested DROP COLUMN n, ADD COLUMN IF NOT EXISTS `n.b` Array(String) DEFAULT ['x'], ADD COLUMN `n.a` Array(String) DEFAULT arrayMap(q -> q.1, nw);
ALTER TABLE t_split_nested DROP COLUMN `n.a`;
SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_split_nested' AND default_expression != '' ORDER BY name;

SELECT 'accepted: the name is not the Nested';

CREATE TABLE t_other_names (id UInt64, x String, arr Array(String), j JSON, c String DEFAULT toString(j.tags),
    INDEX i arrayMap(nw -> length(nw), arr) TYPE bloom_filter, INDEX k x TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_other_names ADD COLUMN `nw.a` Array(String), ADD COLUMN `splitByNonAlpha.a` Array(String), ADD COLUMN `tags.k` Array(String);
INSERT INTO t_other_names (id, j, `tags.k`) VALUES (1, '{"tags" : "json_value"}', ['nested_value']);
SELECT c FROM t_other_names;

CREATE TABLE t_ephemeral (id UInt64, public String, nw String EPHEMERAL, d String DEFAULT upper(nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_ephemeral ADD COLUMN `nw.a` Array(String);
INSERT INTO t_ephemeral (id, nw) VALUES (1, 'abc');
SELECT d FROM t_ephemeral;

CREATE TABLE t_alias (id UInt64, public String, nw String ALIAS public, INDEX i nw TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias ADD COLUMN `nw.a` Array(String);

CREATE TABLE t_implicit_index (id UInt64, `nw.a` Array(String), nw String) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_string_columns = 1;
ALTER TABLE t_implicit_index MODIFY COLUMN nw String EPHEMERAL;

SELECT 'accepted: the expression reads the same field as before';

CREATE TABLE t_same_field (id UInt64, public String, tup Tuple(p String), INDEX i length(tup.p) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_same_field ADD COLUMN x UInt8;
ALTER TABLE t_same_field MODIFY COLUMN public LowCardinality(String);
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_same_field' ORDER BY name;

CREATE TABLE t_raw (id UInt64, raw JSON, a String DEFAULT toString(raw.a), b String DEFAULT toString(raw.x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_raw MODIFY COLUMN raw JSON EPHEMERAL;
ALTER TABLE t_raw ADD COLUMN x String;
INSERT INTO t_raw (id, raw, x) VALUES (1, '{"a" : "raw_a", "x" : "raw_x"}', 'column_x');
SELECT a, b FROM t_raw;

CREATE TABLE t_raw_alias (id UInt64, raw JSON, a String DEFAULT toString(raw.a)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_raw_alias MODIFY COLUMN raw JSON ALIAS CAST('{"a" : "alias_a"}', 'JSON');
ALTER TABLE t_raw_alias MODIFY COLUMN raw JSON DEFAULT CAST('{"a" : "default_a"}', 'JSON');
INSERT INTO t_raw_alias (id) VALUES (1);
SELECT a FROM t_raw_alias;

-- An `ALIAS` is computed on read, where the name of an `EPHEMERAL` column means the field.
CREATE TABLE t_ephemeral_field (id UInt64, tup Tuple(p String, q String), `tup.p` String EPHEMERAL, x String ALIAS upper(`tup.p`), y String ALIAS upper(tup.p)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_ephemeral_field (id, tup, `tup.p`) VALUES (1, ('field', ''), 'ephemeral');
ALTER TABLE t_ephemeral_field RENAME COLUMN `tup.p` TO `tup.q`;
SELECT x, y FROM t_ephemeral_field;
ALTER TABLE t_ephemeral_field DROP COLUMN `tup.q`;
ALTER TABLE t_ephemeral_field ADD COLUMN `tup.p` String EPHEMERAL;
SELECT x, y FROM t_ephemeral_field;

SELECT 'accepted: the name is a column again';

CREATE TABLE t_visible_again (id UInt64, nw String EPHEMERAL, `nw.a` Array(String), INDEX i length(toString(nw)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_visible_again MODIFY COLUMN nw String DEFAULT 'x';
SELECT name, default_kind FROM system.columns WHERE database = currentDatabase() AND table = 't_visible_again' AND name = 'nw';

SELECT 'accepted: the expression reads an alias';

CREATE TABLE t_projection_alias (ts DateTime, day Date, PROJECTION p (SELECT toDate(ts) AS day, count() GROUP BY day)) ENGINE = MergeTree ORDER BY ts;
ALTER TABLE t_projection_alias DROP COLUMN day;
ALTER TABLE t_projection_alias ADD COLUMN day Date; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_alias DROP PROJECTION p, ADD COLUMN day Date, ADD PROJECTION p (SELECT toDate(ts) AS day, count() GROUP BY day);
SELECT name, query FROM system.projections WHERE database = currentDatabase() AND table = 't_projection_alias';

-- The first part of `tp.a` is an alias.
CREATE TABLE t_tuple_alias (id UInt64, public String, tp Tuple(a String), c String DEFAULT concat((CAST(tuple(public), 'Tuple(a String)') AS tp).1, tp.a)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_tuple_alias DROP COLUMN tp;
INSERT INTO t_tuple_alias (id, public) VALUES (1, 'public');
SELECT c FROM t_tuple_alias;

-- The other branch of a literal condition is never read.
CREATE TABLE t_ttl_literal (id UInt64, d Date, d2 Date, c String TTL if(1, d, d2)) ENGINE = MergeTree ORDER BY id TTL if(1, d, d2);
ALTER TABLE t_ttl_literal DROP COLUMN d2;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_ttl_literal' ORDER BY name;
ALTER TABLE t_ttl_literal ADD COLUMN d2 Date;

-- `dummy` in the subquery is the column of the other table.
CREATE TABLE t_ttl_subquery (id UInt64, d Date) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000) DELETE WHERE id IN (SELECT dummy FROM system.one);
ALTER TABLE t_ttl_subquery ADD COLUMN dummy UInt64;
ALTER TABLE t_ttl_subquery DROP COLUMN dummy;

-- In a `TTL` these names are tables.
CREATE TABLE t_set (id UInt64) ENGINE = Set;
CREATE TABLE t_join (id UInt64, v UInt64) ENGINE = Join(ANY, LEFT, id);
CREATE TABLE t_ttl_table (id UInt64, d Date) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000) DELETE WHERE id IN {CLICKHOUSE_DATABASE:Identifier}.t_set AND joinGet({CLICKHOUSE_DATABASE:Identifier}.t_join, 'v', id) = 1;
ALTER TABLE t_ttl_table ADD COLUMN `t_set.a` Array(String), ADD COLUMN `t_join.a` Array(String);

SELECT 'accepted: the column keeps its name or is renamed';

CREATE TABLE t_field_goes_away (id UInt64, public String, tup Tuple(p String), `tup.p` String ALIAS public, INDEX i length(tup.p) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_goes_away DROP COLUMN tup;
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_field_goes_away' AND creation = 'Explicit';

CREATE TABLE t_field_renamed (id UInt64, public String, tup Tuple(p String), `tup.p` String ALIAS public, INDEX i length(`tup.p`) TYPE minmax)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
ALTER TABLE t_field_renamed RENAME COLUMN `tup.p` TO q;
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_field_renamed' AND creation = 'Explicit';
ALTER TABLE t_field_renamed RENAME COLUMN q TO `tup.p`;
ALTER TABLE t_field_renamed DROP INDEX i, DROP COLUMN `tup.p`, ADD INDEX i length(tup.p) TYPE minmax;
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_field_renamed' AND creation = 'Explicit';

CREATE TABLE t_exact_alias (id UInt64, tup Tuple(p String), `tup.p` String ALIAS 'alias', `other.p` String ALIAS 'a', x String ALIAS upper(tup.p), y String DEFAULT upper(other.p)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_exact_alias DROP COLUMN tup, MODIFY COLUMN `other.p` String DEFAULT 'b';
INSERT INTO t_exact_alias (id, `other.p`) VALUES (1, 'b');
SELECT x, y FROM t_exact_alias;

SELECT 'accepted: APPLY gets a new column, or the definition is written again';

CREATE TABLE t_matcher_add (id UInt64, open String, secret String, PROJECTION p (SELECT id, COLUMNS('^open') APPLY (length) ORDER BY id),
    CONSTRAINT r CHECK length(toString(tuple(COLUMNS('^open')))) < 20) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_add ADD COLUMN open2 String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_add ADD COLUMN open2 String, MODIFY CONSTRAINT r CHECK length(toString(tuple(COLUMNS('^open')))) < 20;
ALTER TABLE t_matcher_add RENAME COLUMN secret TO s;
ALTER TABLE t_matcher_add DROP PROJECTION p, DROP CONSTRAINT r, RENAME COLUMN s TO open_secret, ADD PROJECTION p (SELECT id, length(toString(tuple(COLUMNS('^open')))) AS x ORDER BY x);
INSERT INTO t_matcher_add VALUES (1, 'a', 'secret', 'b');
SELECT * FROM t_matcher_add;

SELECT 'accepted: a list has its own order';

CREATE TABLE t_position_list (id UInt64, a String, b String, PROJECTION p (SELECT id, tuple(COLUMNS(b, a)).1 AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_list MODIFY COLUMN b String FIRST;
CREATE TABLE t_position_list_check (id UInt64, a String, b String, CONSTRAINT r CHECK tuple(COLUMNS(b, a)).1 = 'b') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_list_check MODIFY COLUMN b String FIRST;
ALTER TABLE t_position_list_check RENAME COLUMN b TO c;
SELECT extract(create_table_query, 'COLUMNS\\([^)]*\\)') FROM system.tables WHERE database = currentDatabase() AND name = 't_position_list_check';

SELECT 'accepted: the matcher only copies the columns, or selects the fields of a column';

CREATE TABLE t_matcher_copy (id UInt64, a String, m String MATERIALIZED upper(a), tup Tuple(p String, q String),
    PROJECTION p (SELECT * ORDER BY a), PROJECTION q (SELECT id, length(concat(tup.*)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_copy MODIFY COLUMN m REMOVE MATERIALIZED;
INSERT INTO t_matcher_copy VALUES (1, 'a', 'm', ('p', 'q'));
SELECT * FROM t_matcher_copy;

-- `ORDER BY *` sorts only by the last column.
CREATE TABLE t_matcher_key (id UInt64, a String, b String, PROJECTION p (SELECT id ORDER BY *)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_key ADD COLUMN c String FIRST;
ALTER TABLE t_matcher_key DROP COLUMN a;
SELECT sorting_key FROM system.projections WHERE database = currentDatabase() AND table = 't_matcher_key';

SELECT 'accepted: EXCEPT and FROM do not name a column to read';

CREATE TABLE t_except (id UInt64, open String, secret String, other String, PROJECTION p (SELECT * EXCEPT (secret) ORDER BY id),
    PROJECTION q (SELECT id, length(toString(tuple(* EXCEPT (secret, other, later)))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_except RENAME COLUMN other TO open2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_except DROP COLUMN secret;
ALTER TABLE t_except ADD COLUMN later String;
INSERT INTO t_except VALUES (1, 'open', 'other', 'later');
SELECT * FROM t_except;

CREATE TABLE t_subquery_source (k UInt64, nw String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_subquery_table (id UInt64, PROJECTION p (SELECT id, (SELECT max(k) FROM t_subquery_source) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_subquery_table ADD COLUMN t_subquery_source String;

DROP TABLE t_subquery_table, t_subquery_source, t_except, t_matcher_key, t_matcher_copy, t_position_list_check, t_position_list, t_matcher_add,
    t_exact_alias, t_field_renamed, t_field_goes_away, t_ttl_table, t_join, t_set, t_ttl_subquery, t_ttl_literal, t_tuple_alias,
    t_projection_alias, t_visible_again, t_ephemeral_field, t_raw_alias, t_raw, t_same_field, t_implicit_index, t_alias, t_ephemeral, t_other_names,
    t_split_nested, t_nested_default, t_column_later, t_modify_again, t_again;
