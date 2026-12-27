-- A skip index, a projection, a default, a constraint and a TTL keep their text. An `ALTER` is refused when a name in such a text would
-- then read another column than the one that it was written for: a field of a column, or a whole `Nested`. A name may not lose its column
-- either, because it would read the next column with this name. For the same reason a name that means nothing, or that is an alias, may not
-- get a column. A `Nested`, `*` and `COLUMNS` keep the same columns in the same order.

-- Decides which one an `INSERT` reads if a name can mean two columns.
SET analyzer_compatibility_prefer_alias_over_subcolumn = 0;

SELECT 'a column becomes a Nested';

CREATE TABLE t_index (id UInt64, o String, nw String, INDEX i length(concat(toString(nw), o)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_index DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index RENAME COLUMN o TO o2, DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- `ADD INDEX` does nothing here, so it does not allow anything.
ALTER TABLE t_index ADD INDEX IF NOT EXISTS i id TYPE minmax, DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index ADD INDEX IF NOT EXISTS i id TYPE set(nw), DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index ADD INDEX IF NOT EXISTS i length(toString(nw)) TYPE minmax, DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index ADD COLUMN `nw.a` Array(String);
ALTER TABLE t_index DROP COLUMN nw; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index MODIFY COLUMN nw String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_index CLEAR COLUMN nw;
ALTER TABLE t_index RENAME COLUMN nw TO zz, RENAME COLUMN o TO o2;
SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_index' AND creation = 'Explicit';

CREATE TABLE t_projection (id UInt64, nw String, PROJECTION p (SELECT id, length(toString(nw)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_projection DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- `MODIFY PROJECTION` changes the settings, not the query.
ALTER TABLE t_projection DROP COLUMN nw, ADD COLUMN nw Nested(a String),
    MODIFY PROJECTION p (SELECT id, length(toString(nw)) AS x ORDER BY x) WITH SETTINGS (index_granularity = 128); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_projection_index (id UInt64, nw String, PROJECTION p INDEX length(toString(nw)) TYPE basic) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_projection_index DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A constant condition in the session of the `ALTER` does not hide the name.
CREATE TABLE t_default (id UInt64, nw String, c String DEFAULT if(getSetting('max_threads') = 7, '', toString(nw))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_default DROP COLUMN nw, ADD COLUMN nw Nested(a String) SETTINGS max_threads = 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_member (id UInt64, nw String, `nw.s` String, INDEX i length(toString(nw)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_member DROP COLUMN nw, MODIFY COLUMN `nw.s` Array(String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_rename_to_member (id UInt64, nw String, arr Array(String), INDEX i length(toString(nw)) TYPE minmax)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
ALTER TABLE t_rename_to_member DROP COLUMN nw, RENAME COLUMN arr TO `nw.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'the text of the same ALTER names another column';

CREATE TABLE t_new_index (id UInt64, x String, `nw.a` Array(String), `splitByNonAlpha.a` Array(String)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_new_index ADD INDEX i length(toString(x)) TYPE minmax, RENAME COLUMN x TO nw, DROP COLUMN nw; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_new_index ADD INDEX i length(toString(nw)) TYPE minmax, DROP INDEX i, ADD INDEX i length(toString(x)) TYPE minmax,
    RENAME COLUMN x TO nw, DROP COLUMN nw; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The name of a tokenizer is not a column.
ALTER TABLE t_new_index ADD INDEX i toString(x) TYPE text(tokenizer = splitByNonAlpha);
ALTER TABLE t_new_index RENAME COLUMN x TO splitByNonAlpha, DROP COLUMN splitByNonAlpha; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a qualified name';

CREATE TABLE t_qualified_projection (id UInt64, nw String, PROJECTION p (SELECT id, length(toString(one.nw)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_qualified_projection DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_tuple_index (id UInt64, `nw.a` Array(String), _analyze_expression_table Tuple(nw String),
    INDEX i length(toString(_analyze_expression_table.nw)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_tuple_index MODIFY COLUMN _analyze_expression_table Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_tuple_default (id UInt64, public String, `nw.a` Array(String), dummy Tuple(nw String), c String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_tuple_default MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_tuple_default RENAME COLUMN dummy TO dd; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_tuple_default MODIFY COLUMN dummy Tuple(nw String) ALIAS tuple(public); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The tuple hides the `Nested`.
INSERT INTO t_tuple_default (id, dummy, `nw.a`) VALUES (1, tuple('from_tuple'), ['from_nested']);
SELECT c FROM t_tuple_default;

CREATE TABLE t_tuple_in (id UInt64, public String, `nw.a` Array(String), dummy Tuple(nw Array(Tuple(String))), c UInt8 DEFAULT tuple(public) IN dummy.nw) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_tuple_in MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `dummy.nw` as one name is an alias here, and the two parts `dummy` and `nw` are the field.
CREATE TABLE t_quoted (id UInt64, public String, `nw.a` Array(String), dummy Tuple(nw String),
    c String DEFAULT concat(public AS `dummy.nw`, toString(dummy.nw))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_quoted MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- What `b` could read does not count for the column that takes its name.
CREATE TABLE t_renamed_default (id UInt64, `nw.a` Array(String), dummy Tuple(nw String), b String DEFAULT toString(nw), a String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_renamed_default DROP COLUMN b, RENAME COLUMN a TO b, MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'the column stays, but does not hide the Nested any more';

CREATE TABLE t_hidden (id UInt64, public String, `nw.a` Array(String), nw String, INDEX i length(toString(_analyze_expression_table.nw)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden MODIFY COLUMN nw String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_default (id UInt64, public String, `nw.a` Array(String), nw String, c String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_default MODIFY COLUMN nw String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_alias (id UInt64, `nw.a` Array(String), nw String, k String ALIAS toString(nw), INDEX i length(k) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_alias MODIFY COLUMN nw String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_by_dotted (id UInt64, public String, `nw.a` Array(String), `dummy.nw` String, c String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_by_dotted MODIFY COLUMN `dummy.nw` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_hidden_by_dotted MODIFY COLUMN `dummy.nw` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- An index over an `EPHEMERAL` column reads the `Nested`. After the `RENAME` it would read another one.
CREATE TABLE t_other_nested (id UInt64, nw String EPHEMERAL, `nw.a` Array(String), `zz.a` Array(String), INDEX i length(toString(nw)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_other_nested RENAME COLUMN nw TO zz; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_tuple (id UInt64, public String, `nw.a` Array(String), one Tuple(nw String) ALIAS tuple(public),
    PROJECTION p (SELECT id, length(toString(one.nw)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_tuple DROP COLUMN one; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_tuple_kind (id UInt64, public String, `nw.a` Array(String), one Tuple(nw String) ALIAS tuple(public),
    INDEX i if(toTypeName(public) = 'String', id, length(toString(one.nw))) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_tuple_kind MODIFY COLUMN one Tuple(nw String) EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a column becomes a field of another column';

CREATE TABLE t_field_index (id UInt64, public String, tup Tuple(p String), `tup.p` String ALIAS public, INDEX i length(`tup.p`) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_index DROP COLUMN `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_index MODIFY COLUMN `tup.p` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- This `RENAME` does nothing.
ALTER TABLE t_field_index DROP COLUMN `tup.p`, RENAME COLUMN IF EXISTS `tup.p` TO tup; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_two_parts (id UInt64, public String, tup Tuple(p String), `tup.p` String ALIAS public, INDEX i length(tup.p) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_two_parts DROP COLUMN `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- An index reads an `ALIAS` column, but not an `EPHEMERAL` one.
ALTER TABLE t_field_two_parts MODIFY COLUMN `tup.p` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_three_parts (id UInt64, public String, a Tuple(b Tuple(c String)), `a.b` Tuple(c String) ALIAS tuple(public), `a.b.c` String ALIAS public,
    INDEX i length(a.b.c) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_three_parts MODIFY COLUMN `a.b.c` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_stored_later (id UInt64, public String, tup Tuple(p String) EPHEMERAL, `tup.p` String EPHEMERAL,
    INDEX i if(toTypeName(public) = 'String', id, length(tup.p)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_stored_later MODIFY COLUMN tup Tuple(p String) DEFAULT tuple(''); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_json (id UInt64, public String, j JSON, `j.a` String ALIAS public, INDEX i length(toString(`j.a`)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_json DROP COLUMN `j.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_size (id UInt64, arr Array(String), `arr.size0` UInt64 ALIAS id, INDEX i `arr.size0` + 1 TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_size DROP COLUMN `arr.size0`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_default (id UInt64, public String, tup Tuple(p String), `tup.p` String ALIAS public,
    c String DEFAULT if(getSetting('max_threads') = 7, '', toString(`tup.p`))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_default DROP COLUMN `tup.p` SETTINGS max_threads = 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_default DROP COLUMN `tup.p`, RENAME COLUMN c TO c2 SETTINGS max_threads = 7; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_same_alter (id UInt64, public String, tup Tuple(p String), z String ALIAS public)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
ALTER TABLE t_field_same_alter ADD COLUMN `tup.p` String ALIAS public, ADD INDEX i length(`tup.p`) TYPE minmax, DROP COLUMN `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_same_alter ADD INDEX i length(z) TYPE minmax, RENAME COLUMN z TO `tup.p`, DROP COLUMN `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `MergeTree` does not allow this pair of columns.
CREATE TABLE t_field_check (id UInt64, tup Tuple(p String), `tup.p` String, CONSTRAINT c CHECK `tup.p` != 'x') ENGINE = Memory;
ALTER TABLE t_field_check DROP COLUMN `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_ttl (id UInt64, d Date, arr Array(String), `arr.size0` UInt64) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000 + `arr.size0`);
ALTER TABLE t_field_ttl DROP COLUMN `arr.size0`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_field_ttl_where (id UInt64, d Date, arr Array(String), `arr.size0` UInt64) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000) DELETE WHERE `arr.size0` = 1;
ALTER TABLE t_field_ttl_where DROP COLUMN `arr.size0`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_field_ttl_set (id UInt64, d Date, x UInt64, arr Array(String), `arr.size0` UInt64) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(10000) GROUP BY id SET x = max(`arr.size0`);
ALTER TABLE t_field_ttl_set DROP COLUMN `arr.size0`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_field_column_ttl (id UInt64, d Date, arr Array(String), `arr.size0` UInt64, c String TTL d + toIntervalDay(10000 + `arr.size0`)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_column_ttl DROP COLUMN `arr.size0`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_column_ttl DROP COLUMN `arr.size0`, RENAME COLUMN c TO c2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a field becomes a plain column';

CREATE TABLE t_field_to_column (id UInt64, secret String, dummy Tuple(secret String), c String DEFAULT toString(dummy.secret)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_to_column MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_to_column MODIFY COLUMN dummy Tuple(secret String) ALIAS tuple('x'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Each analysis gives its own name to the table: `dummy` for a default, `one` for a projection, `_analyze_expression_table` for an index.
CREATE TABLE t_table_name_index (id UInt64, public String, secret String, `_analyze_expression_table.secret` String ALIAS public, `_analyze_expression_db._analyze_expression_table.secret` String,
    INDEX i length(_analyze_expression_table.secret) TYPE minmax, INDEX j length(_analyze_expression_db._analyze_expression_table.secret) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_table_name_index MODIFY COLUMN `_analyze_expression_table.secret` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_table_name_index MODIFY COLUMN `_analyze_expression_db._analyze_expression_table.secret` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_table_name_default (id UInt64, public String, secret String, `dummy.secret` String, `dummy.dummy.secret` String, `dummy.later` String,
    a String DEFAULT toString(dummy.secret), b String DEFAULT toString(dummy.dummy.secret), c String DEFAULT toString(dummy.later)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_table_name_default MODIFY COLUMN `dummy.secret` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_table_name_default MODIFY COLUMN `dummy.dummy.secret` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_table_name_default MODIFY COLUMN `dummy.later` String ALIAS public;
ALTER TABLE t_table_name_default ADD COLUMN later String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- With `analyzer_compatibility_prefer_alias_over_subcolumn = 1` the name would read the new column, although the longer name is a stored column.
CREATE TABLE t_table_name_projection (id UInt64, `one.later` String, `system.one.later2` String,
    PROJECTION p (SELECT id, length(one.later) AS x ORDER BY x), PROJECTION q (SELECT id, length(system.one.later2) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_table_name_projection ADD COLUMN later String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_table_name_projection ADD COLUMN later2 String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a column of the table gets into a matcher';

CREATE TABLE t_matcher_rename (id UInt64, open String, secret String, PROJECTION p (SELECT id, length(toString(tuple(COLUMNS('^open')))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_rename RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_rename ADD COLUMN open2 String, DROP COLUMN open2, RENAME COLUMN secret TO open2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_rename DROP PROJECTION p, ADD PROJECTION q (SELECT id, length(toString(tuple(COLUMNS('^open')))) AS x ORDER BY x), RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_matcher_except (id UInt64, open String, secret String, PROJECTION p (SELECT id, length(toString(tuple(* EXCEPT ('^(id|secret)')))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_except RENAME COLUMN secret TO s2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_matcher_replace (id UInt64, open String, open2 String, PROJECTION p (SELECT id, length(toString(tuple(COLUMNS('^open') REPLACE ('' AS open2)))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_replace RENAME COLUMN open2 TO open3; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_matcher_apply (id UInt64, open String, secret String, PROJECTION p (SELECT id, COLUMNS('^open') APPLY (length) ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_apply RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The outer matcher only copies columns, but the one inside `REPLACE` does not.
CREATE TABLE t_matcher_in_matcher (id UInt64, open String, secret String,
    PROJECTION p (SELECT COLUMNS('^(id|open)$') REPLACE (toUInt64(length(toString(tuple(COLUMNS('^open'))))) AS id) ORDER BY open)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_in_matcher RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_matcher_kind (id UInt64, open String, m String MATERIALIZED open, PROJECTION p (SELECT id, length(toString(tuple(one.*))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_kind MODIFY COLUMN m REMOVE MATERIALIZED; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_kind DROP COLUMN m, ADD COLUMN m String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_kind DROP COLUMN m;

CREATE TABLE t_matcher_projection_index (id UInt64, open UInt64, secret UInt64, PROJECTION p INDEX COLUMNS('^open') TYPE basic) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_projection_index RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_matcher_check (id UInt64, open String, secret String, open_alias String ALIAS open, CONSTRAINT r CHECK length(toString(tuple(COLUMNS('^open')))) < 100) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_check RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_matcher_check MODIFY COLUMN open_alias String DEFAULT 'x'; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a position in a matcher or in a Nested becomes another column';

CREATE TABLE t_position_matcher (id UInt64, open String, open2 String, secret String, PROJECTION p (SELECT id, tuple(COLUMNS('^open')).1 AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_matcher MODIFY COLUMN open2 String FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_matcher ADD COLUMN open3 String FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The position can be counted from the end.
ALTER TABLE t_position_matcher ADD COLUMN open3 String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_matcher DROP COLUMN open; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_matcher DROP COLUMN open2, ADD COLUMN open2 String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_matcher MODIFY COLUMN secret String FIRST, ADD COLUMN later String FIRST;

CREATE TABLE t_position_matcher_check (id UInt64, open String, open2 String, CONSTRAINT r CHECK tuple(COLUMNS('^open')).1 != 'x') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_matcher_check MODIFY COLUMN open2 String FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_matcher_check RENAME COLUMN open TO open9, RENAME COLUMN open2 TO open1;
ALTER TABLE t_position_matcher_check MODIFY COLUMN open9 String MATERIALIZED 'x';
ALTER TABLE t_position_matcher_check MODIFY COLUMN open1 String FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_position_index (id UInt64, `nw.a` Array(String), `nw.b` Array(String), `nw.c` Array(String) ALIAS `nw.b`,
    INDEX i arrayMap(q -> q.a, nw) TYPE bloom_filter) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_index DROP COLUMN `nw.a`, RENAME COLUMN `nw.b` TO `nw.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_index MODIFY COLUMN `nw.b` Array(String) FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The index does not read an `ALIAS` column of the `Nested`.
ALTER TABLE t_position_index MODIFY COLUMN `nw.c` Array(String) DEFAULT []; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_index RENAME COLUMN `nw.b` TO `nw.x`;

CREATE TABLE t_position_default (id UInt64, `nw.a` Array(String), `nw.b` Array(String), c String DEFAULT toString(arrayMap(q -> q.1, nw))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_default MODIFY COLUMN `nw.b` Array(String) FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_default ADD COLUMN `nw.d` Array(String) FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_default ADD COLUMN `nw.d` Array(String) FIRST, MODIFY COLUMN c DEFAULT toString(arrayMap(q -> q.2, nw));

CREATE TABLE t_position_projection (id UInt64, `nw.a` Array(String), `nw.b` Array(String), PROJECTION p (SELECT id, arrayMap(q -> q.1, nw) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_projection DROP COLUMN `nw.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_position_projection ADD COLUMN `nw.d` Array(String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a name with and without the table is one of two columns';

CREATE TABLE t_exact_or_qualified (id UInt64, secret String, `dummy.secret` String, c String DEFAULT dummy.secret) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_exact_or_qualified RENAME COLUMN secret TO old_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_exact_or_qualified DROP COLUMN secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_exact_or_field (id UInt64, tup Tuple(p String), `dummy.tup.p` String, c String DEFAULT dummy.tup.p) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_exact_or_field DROP COLUMN tup; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_exact_or_nested (id UInt64, `dummy.nw` String, c String DEFAULT toTypeName(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_exact_or_nested ADD COLUMN `nw.a` Array(String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- An `INSERT` that does not get the column `dummy.x` reads the field or the `Nested`.
CREATE TABLE t_alias_or_field (id UInt64, dummy Tuple(secret String), `dummy.secret` String ALIAS 'alias', c String DEFAULT dummy.secret) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_or_field MODIFY COLUMN dummy Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_or_field DROP COLUMN dummy; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_alias_or_field (id, dummy) VALUES (1, tuple('from_field'));
SELECT c, dummy.secret FROM t_alias_or_field;
CREATE TABLE t_alias_or_nested (id UInt64, `nw.a` Array(String), `dummy.nw` String ALIAS 'alias', c String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_or_nested DROP COLUMN `nw.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_default_or_nested (id UInt64, `nw.a` Array(String), `dummy.nw` String DEFAULT 'default', c String DEFAULT toString(dummy.nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_default_or_nested DROP COLUMN `nw.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a field becomes a column of the same name';

CREATE TABLE t_field_to_alias (id UInt64, public String, tup Tuple(p String), z String ALIAS public, INDEX i length(`tup.p`) TYPE minmax)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
ALTER TABLE t_field_to_alias ADD COLUMN `tup.p` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_field_to_alias RENAME COLUMN z TO `tup.p`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_to_alias_two_parts (id UInt64, public String, tup Tuple(p String), INDEX i length(tup.p) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_to_alias_two_parts ADD COLUMN `tup.p` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_field_to_alias_json (id UInt64, public String, j JSON, INDEX i length(toString(`j.a`)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_field_to_alias_json ADD COLUMN `j.a` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `MergeTree` does not allow a stored column with the name of a field.
CREATE TABLE t_field_to_stored (id UInt64, arr Array(String), c UInt64 DEFAULT arr.size0 + 1) ENGINE = Memory;
ALTER TABLE t_field_to_stored ADD COLUMN `arr.size0` UInt64; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a name in a subquery';

CREATE TABLE t_subquery_source (k UInt64, nw String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_subquery (id UInt64, nw String, PROJECTION p (SELECT id, (SELECT nw FROM t_subquery_source LIMIT 1) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_subquery DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_correlated (id UInt64, nw String, PROJECTION p (SELECT id, (SELECT toString(nw)) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_correlated DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a condition that is constant now hides that the name loses its column';

CREATE TABLE t_lost_default (id UInt64, x String, c UInt64 DEFAULT if(getSetting('max_threads') = 7, 1, length(x))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_default DROP COLUMN x SETTINGS max_threads = 7; -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t_lost_field (id UInt64, tup Tuple(p String), c UInt64 DEFAULT if(getSetting('max_threads') = 7, 1, length(tup.p))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_field MODIFY COLUMN tup Tuple(q String) SETTINGS max_threads = 7; -- { serverError UNKNOWN_IDENTIFIER }

-- `tup.p` in two parts is not the alias.
CREATE TABLE t_lost_not_alias (id UInt64, public String, tup Tuple(p String),
    c String DEFAULT concat(public AS `tup.p`, if(getSetting('max_threads') = 7, '', tup.p))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_not_alias DROP COLUMN tup SETTINGS max_threads = 7; -- { serverError UNKNOWN_IDENTIFIER }

-- The condition changes with the type of `public`.
CREATE TABLE t_lost_index (id UInt64, public String, x String, INDEX i if(toTypeName(public) = 'String', id, length(x)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_index DROP COLUMN x; -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t_lost_projection (id UInt64, public String, x String,
    PROJECTION p (SELECT id, if(toTypeName(public) = 'String', id, length(x)) AS z ORDER BY z)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_projection DROP COLUMN x; -- { serverError UNKNOWN_IDENTIFIER }

-- The analysis executes the subquery. The result can change with the data of its table.
CREATE TABLE t_lost_ttl (id UInt64, d Date, x String) ENGINE = MergeTree ORDER BY id
TTL d + toIntervalDay(10000) DELETE WHERE if((SELECT dummy = 0 FROM system.one), 1, length(x) = 3);
ALTER TABLE t_lost_ttl DROP COLUMN x; -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t_lost_assume (id UInt64, x String,
    CONSTRAINT r ASSUME if((SELECT dummy = 0 FROM system.one), 1, length(x)) < 5) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_assume DROP COLUMN x; -- { serverError UNKNOWN_IDENTIFIER }

CREATE TABLE t_lost_check (id UInt64, x String, CONSTRAINT r CHECK if(1, id, length(x)) < 5) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_lost_check DROP COLUMN x; -- { serverError UNKNOWN_IDENTIFIER }

SELECT 'a condition that is constant now hides that the name gets a column';

CREATE TABLE t_hidden_new_index (id UInt64, public String, y String, INDEX i if(toTypeName(public) = 'String', id, length(x)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_new_index ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_hidden_new_index RENAME COLUMN y TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- `ADD INDEX` does nothing here, so the text is not a new one.
ALTER TABLE t_hidden_new_index ADD INDEX IF NOT EXISTS i id TYPE minmax, ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_new_projection (id UInt64, public String,
    PROJECTION p (SELECT id, if(toTypeName(public) = 'String', id, length(x)) AS z ORDER BY z)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_new_projection ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_new_field (id UInt64, public String, tup Tuple(p String),
    INDEX i if(toTypeName(public) = 'String', id, length(tup.q)) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_new_field MODIFY COLUMN tup Tuple(p String, q String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_new_default (id UInt64, c UInt64 DEFAULT if(getSetting('max_threads') = 7, 1, length(x))) ENGINE = MergeTree ORDER BY id SETTINGS max_threads = 7;
ALTER TABLE t_hidden_new_default ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_hidden_new_default RENAME COLUMN c TO c2, ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_new_check (id UInt64, CONSTRAINT r CHECK if(1, id, length(x)) < 5) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_hidden_new_check ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_hidden_new_ttl (id UInt64, d Date) ENGINE = MergeTree ORDER BY id
TTL d + toIntervalDay(10000) DELETE WHERE if((SELECT dummy = 0 FROM system.one), 1, length(x) = 3);
ALTER TABLE t_hidden_new_ttl ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'an alias does not let a column in';

-- With `prefer_column_name_to_alias = 1` the name would read the column.
CREATE TABLE t_alias_default (id UInt64, public String, y String, c UInt64 DEFAULT length(x) + length(toString(public) AS x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_default ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_default RENAME COLUMN y TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_alias_column (id UInt64, public String, c String ALIAS concat(public AS later, later)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_column ADD COLUMN later String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_dotted_alias (id UInt64, public String, c String DEFAULT concat(public AS `tup.p`, `tup.p`)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_dotted_alias ADD COLUMN tup Tuple(p String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO t_dotted_alias (id, public) VALUES (1, 'public');
SELECT c FROM t_dotted_alias;

-- The name stands inside its own alias, or outside of the lambda that has the alias, so it does not read the alias.
CREATE TABLE t_alias_around (id UInt64, public String, PROJECTION p (SELECT id, if(toTypeName(public) = 'String', id, length(x)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_around ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_alias_in_lambda (id UInt64, public String, arr Array(String),
    PROJECTION p (SELECT id, if(toTypeName(public) = 'String', length(arrayMap(q -> (q AS x), arr)), length(x)) AS z ORDER BY z)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_in_lambda ADD COLUMN x String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_alias_in_expression (ts DateTime, PROJECTION p (SELECT toDate(ts) AS day, toMonday(day) AS week, count() GROUP BY day, week)) ENGINE = MergeTree ORDER BY ts;
ALTER TABLE t_alias_in_expression ADD COLUMN day Date; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_alias_in_order_by (ts DateTime, PROJECTION p (SELECT ts, toDate(ts) AS day ORDER BY toMonday(day))) ENGINE = MergeTree ORDER BY ts;
ALTER TABLE t_alias_in_order_by ADD COLUMN day Date; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The same in one `ALTER`.
CREATE TABLE t_alias_same_alter (id UInt64, public String, secret String, ts DateTime) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_same_alter ADD COLUMN c String DEFAULT concat(public AS x, x), RENAME COLUMN secret TO x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_same_alter ADD PROJECTION p (SELECT toDate(ts) AS day, count() GROUP BY day), ADD COLUMN day Date; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `current_user` is a function without parentheses, not an alias.
CREATE TABLE t_function_name (id UInt64, PROJECTION p (SELECT id, current_user ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_function_name ADD COLUMN current_user String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `day` in `ORDER BY` reads the alias, but `public` inside this alias reads `day` again, which would then be the column.
CREATE TABLE t_alias_cycle (id UInt64, public String, PROJECTION p (SELECT id, day, day AS public, upper(public) AS day ORDER BY day)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_cycle ADD COLUMN day String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_alias_cycle_order_by (id UInt64, public String, PROJECTION p (SELECT id, day, upper(public) AS day ORDER BY tuple(day AS public))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_cycle_order_by ADD COLUMN day String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_alias_cycle_tuple (id UInt64, x String, public Tuple(String),
    PROJECTION p (SELECT id, day, if(toTypeName(x) = 'String', toString(id), toString(public)) AS day, tuple(day) AS public ORDER BY day)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_cycle_tuple ADD COLUMN day String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The first part of `day.q` is an alias. When `public` loses `q`, the name would read the column.
CREATE TABLE t_alias_field (id UInt64, public Tuple(q String), PROJECTION p (SELECT id, public AS day, day.q ORDER BY day.q)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_field ADD COLUMN `day.q` String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `ORDER BY day` is refused too, although it would not read the column.
CREATE TABLE t_alias_order_by (id UInt64, ts DateTime, y Date, PROJECTION p (SELECT id, toDate(ts) AS day ORDER BY day)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_order_by ADD COLUMN day Date; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_alias_order_by RENAME COLUMN y TO day; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'the type decides between a field and a column';

CREATE TABLE t_type_of_alias (id UInt64, public Tuple(secret String), secret String, other String, PROJECTION p (SELECT id, public AS one, length(toString(one.secret)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_of_alias MODIFY COLUMN public String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_type_of_alias MODIFY COLUMN public Tuple(zz String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_type_of_alias MODIFY COLUMN public String, MODIFY COLUMN secret Tuple(secret String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
-- The projection does not read these columns.
ALTER TABLE t_type_of_alias MODIFY COLUMN other LowCardinality(String), ADD COLUMN later String;
ALTER TABLE t_type_of_alias RENAME COLUMN other TO other2;

CREATE TABLE t_type_of_alias_default (id UInt64, public Tuple(q String), `day.q` String, c String DEFAULT concat(toString(public AS day), day.q)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_of_alias_default MODIFY COLUMN public String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_type_of_alias_default RENAME COLUMN public TO public2;

CREATE TABLE t_type_of_alias_nested (id UInt64, `nw.secret` Array(String), `nw.a` Array(String), secret String, PROJECTION p (SELECT id, nw AS one, length(toString(one.secret)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_of_alias_nested DROP COLUMN `nw.secret`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `one.secret` is one of two columns, and they swap their types.
CREATE TABLE t_type_of_two (id UInt64, `one.secret` Tuple(p String), secret String, p String, PROJECTION q (SELECT id, one.secret AS one, length(toString(one.p)) AS x ORDER BY x))
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
ALTER TABLE t_type_of_two MODIFY COLUMN `one.secret` String, MODIFY COLUMN secret Tuple(p String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_type_in_matcher (id UInt64, public String, secret String, one Tuple(secret String) ALIAS tuple(public), PROJECTION p (SELECT id, length(one.COLUMNS('^secret$')) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_in_matcher MODIFY COLUMN one String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_type_in_matcher_alias (id UInt64, public Tuple(secret String), secret String, PROJECTION p (SELECT id, public AS one, length(one.COLUMNS('^secret$')) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_in_matcher_alias MODIFY COLUMN public String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_type_in_matcher_lambda (id UInt64, public Array(Tuple(secret String)), secret String,
    PROJECTION p (SELECT id, arrayMap(one -> length(one.COLUMNS('^secret$')), public) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_in_matcher_lambda MODIFY COLUMN public Array(String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The alias or the lambda parameter gets its type from the columns of a matcher.
CREATE TABLE t_type_from_matcher (id UInt64, open Tuple(secret String), open2 String, secret String,
    PROJECTION p (SELECT id, tuple(COLUMNS('^open')).1 AS one, length(toString(one.secret)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_from_matcher MODIFY COLUMN open String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_type_from_matcher MODIFY COLUMN open String, MODIFY COLUMN open2 Tuple(secret String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_type_from_matcher ADD COLUMN later String;

CREATE TABLE t_type_from_matcher_lambda (id UInt64, open Tuple(secret String), secret String,
    PROJECTION p (SELECT id, arrayMap(one -> length(one.COLUMNS('^secret$')), [COLUMNS('^open$')]) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_from_matcher_lambda MODIFY COLUMN open String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

CREATE TABLE t_type_from_matcher_apply (id UInt64, open Tuple(secret String), secret String,
    PROJECTION p (SELECT id, COLUMNS('^open$') APPLY (one -> length(one.COLUMNS('^secret$'))) ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_type_from_matcher_apply MODIFY COLUMN open String; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'accepted: another type, or the definition is written again';

CREATE TABLE t_again (id UInt64, nw String, INDEX i length(toString(nw)) TYPE minmax, PROJECTION p (SELECT id, length(toString(nw)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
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
INSERT INTO t_matcher_add VALUES (1, 'a', 'this value is too long for the constraint', 'b');
INSERT INTO t_matcher_add VALUES (2, 'a', '', 'this value is too long for the constraint'); -- { serverError VIOLATED_CONSTRAINT }
ALTER TABLE t_matcher_add DROP PROJECTION p, DROP CONSTRAINT r, RENAME COLUMN s TO open_secret, ADD PROJECTION p (SELECT id, length(toString(tuple(COLUMNS('^open')))) AS x ORDER BY x);
SELECT * FROM t_matcher_add;

SELECT 'accepted: a list has its own order';

CREATE TABLE t_position_list (id UInt64, a String, b String, PROJECTION p (SELECT id, tuple(COLUMNS(b, a)).1 AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_list MODIFY COLUMN b String FIRST;
CREATE TABLE t_position_list_check (id UInt64, a String, b String, CONSTRAINT r CHECK tuple(COLUMNS(b, a)).1 = 'b') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_position_list_check MODIFY COLUMN b String FIRST;
ALTER TABLE t_position_list_check RENAME COLUMN b TO c;
INSERT INTO t_position_list_check (id, a, c) VALUES (1, 'a', 'b');
SELECT id, a, c FROM t_position_list_check;

SELECT 'accepted: the matcher only copies the columns, or selects the fields of a column';

CREATE TABLE t_matcher_copy (id UInt64, a String, m String MATERIALIZED upper(a), tup Tuple(p String, q String),
    PROJECTION p (SELECT * ORDER BY a), PROJECTION q (SELECT id, length(concat(tup.*)) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_matcher_copy MODIFY COLUMN m REMOVE MATERIALIZED;
INSERT INTO t_matcher_copy VALUES (1, 'a', 'm', ('p', 'q'));
SELECT * FROM t_matcher_copy;

SELECT 'accepted: EXCEPT and FROM do not name a column to read';

CREATE TABLE t_except (id UInt64, open String, secret String, other String, PROJECTION p (SELECT * EXCEPT (secret) ORDER BY id),
    PROJECTION q (SELECT id, length(toString(tuple(* EXCEPT (secret, other, later)))) AS x ORDER BY x)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_except RENAME COLUMN other TO open2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_except DROP COLUMN secret;
ALTER TABLE t_except ADD COLUMN later String;
INSERT INTO t_except VALUES (1, 'open', 'other', 'later');
SELECT * FROM t_except;

CREATE TABLE t_subquery_table (id UInt64, PROJECTION p (SELECT id, (SELECT max(k) FROM t_subquery_source) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_subquery_table ADD COLUMN t_subquery_source String;

SELECT 'refused also in expressions that cannot read a whole Nested';

CREATE TABLE t_ttl (id UInt64, d Date, nw String, `nw.a` Array(String)) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(1000 + length(toString(nw)));
ALTER TABLE t_ttl DROP COLUMN nw; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_check (id UInt64, nw String, `nw.a` Array(String), CONSTRAINT c CHECK toString(nw) != 'x') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_check DROP COLUMN nw; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP TABLE t_index, t_projection, t_projection_index, t_default, t_member, t_rename_to_member, t_new_index, t_qualified_projection,
    t_tuple_index, t_tuple_default, t_tuple_in, t_quoted, t_renamed_default, t_hidden, t_hidden_default, t_hidden_alias, t_hidden_by_dotted, t_other_nested, t_hidden_tuple, t_hidden_tuple_kind,
    t_field_index, t_field_two_parts, t_field_three_parts, t_field_stored_later, t_field_json, t_field_size, t_field_default, t_field_same_alter, t_field_check,
    t_field_ttl, t_field_ttl_where, t_field_ttl_set, t_field_column_ttl, t_field_to_column,
    t_field_to_alias, t_field_to_alias_two_parts, t_field_to_alias_json, t_field_to_stored,
    t_lost_default, t_lost_field, t_lost_not_alias, t_lost_index, t_lost_projection, t_lost_ttl, t_lost_assume, t_lost_check,
    t_hidden_new_index, t_hidden_new_projection, t_hidden_new_field, t_hidden_new_default, t_hidden_new_check, t_hidden_new_ttl, t_column_later,
    t_alias_default, t_alias_column, t_alias_around, t_alias_in_lambda, t_alias_in_expression, t_alias_in_order_by, t_function_name, t_alias_cycle, t_alias_cycle_order_by, t_alias_cycle_tuple, t_alias_field, t_alias_order_by,
    t_subquery, t_subquery_source, t_correlated, t_again, t_modify_again, t_nested_default, t_split_nested, t_other_names, t_ephemeral, t_alias, t_implicit_index,
    t_same_field, t_raw, t_raw_alias, t_visible_again, t_dotted_alias, t_projection_alias, t_tuple_alias, t_ttl_literal, t_ttl_subquery, t_ttl_table, t_set, t_join,
    t_field_goes_away, t_field_renamed, t_ttl, t_check,
    t_table_name_index, t_table_name_default, t_table_name_projection, t_matcher_rename, t_matcher_except, t_matcher_replace, t_matcher_apply, t_matcher_in_matcher, t_matcher_kind,
    t_matcher_projection_index, t_matcher_check, t_matcher_add, t_matcher_copy,
    t_alias_same_alter, t_type_of_alias, t_type_of_alias_default, t_type_of_alias_nested, t_type_in_matcher, t_type_in_matcher_alias, t_type_in_matcher_lambda,
    t_type_from_matcher, t_type_from_matcher_lambda, t_type_from_matcher_apply, t_except, t_subquery_table,
    t_position_matcher, t_position_matcher_check, t_position_index, t_position_default, t_position_projection, t_exact_or_qualified, t_exact_or_field, t_exact_or_nested, t_alias_or_field, t_alias_or_nested, t_default_or_nested,
    t_exact_alias, t_type_of_two, t_position_list, t_position_list_check;
