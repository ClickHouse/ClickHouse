-- A skip index, a projection, a default, a constraint and a TTL keep their text. An `ALTER` is refused when a name in such a text would
-- then read another column than the one that it was written for: a field of a column, or a whole `Nested`. A name may not lose its column
-- either, because it would read the next column with this name. For the same reason a name that means nothing, or that is an alias, may not
-- get a column. A `Nested`, `*` and `COLUMNS` keep the same columns in the same order.
-- The other cases are in `06492_alter_stored_expression_aliases_and_matchers` and `06492_alter_stored_expression_accepted`.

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

-- An index and an `ALIAS` do not find an `EPHEMERAL` column, so they read the field or the `Nested`.
CREATE TABLE t_ephemeral_index (id UInt64, public String, tup Tuple(p String), `tup.p` String EPHEMERAL, INDEX i length(`tup.p`) TYPE minmax) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_ephemeral_index MODIFY COLUMN `tup.p` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_ephemeral_alias (id UInt64, public String, tup Tuple(p String), `tup.p` String EPHEMERAL, z String ALIAS upper(`tup.p`),
    `nw.a` Array(String), nw String EPHEMERAL, k String ALIAS toString(nw)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_ephemeral_alias MODIFY COLUMN `tup.p` String ALIAS public; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_ephemeral_alias RENAME COLUMN nw TO other; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- An `INSERT` computes `z` too, and there the name means the new column.
CREATE TABLE t_alias_in_default (id UInt64, tup Tuple(p String), z String ALIAS upper(`tup.p`), c String DEFAULT z) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_alias_in_default ADD COLUMN `tup.p` String EPHEMERAL; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'a name in a subquery';

CREATE TABLE t_subquery_source (k UInt64, nw String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_subquery (id UInt64, nw String, PROJECTION p (SELECT id, (SELECT nw FROM t_subquery_source LIMIT 1) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_subquery DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
CREATE TABLE t_correlated (id UInt64, nw String, PROJECTION p (SELECT id, (SELECT toString(nw)) AS z ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_correlated DROP COLUMN nw, ADD COLUMN nw Nested(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT 'refused also in expressions that cannot read a whole Nested';

CREATE TABLE t_ttl (id UInt64, d Date, nw String, `nw.a` Array(String)) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(1000 + length(toString(nw)));
ALTER TABLE t_ttl DROP COLUMN nw; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_check (id UInt64, nw String, `nw.a` Array(String), CONSTRAINT c CHECK toString(nw) != 'x') ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_check DROP COLUMN nw; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP TABLE t_check, t_ttl, t_correlated, t_subquery, t_subquery_source, t_alias_in_default, t_ephemeral_alias, t_ephemeral_index, t_field_to_stored, t_field_to_alias_json,
    t_field_to_alias_two_parts, t_field_to_alias, t_default_or_nested, t_alias_or_nested, t_alias_or_field, t_exact_or_nested,
    t_exact_or_field, t_exact_or_qualified, t_table_name_projection, t_table_name_default, t_table_name_index, t_field_to_column,
    t_field_column_ttl, t_field_ttl_set, t_field_ttl_where, t_field_ttl, t_field_check, t_field_same_alter, t_field_default, t_field_size,
    t_field_json, t_field_stored_later, t_field_three_parts, t_field_two_parts, t_field_index, t_hidden_tuple_kind, t_hidden_tuple,
    t_other_nested, t_hidden_by_dotted, t_hidden_alias, t_hidden_default, t_hidden, t_renamed_default, t_quoted, t_tuple_in,
    t_tuple_default, t_tuple_index, t_qualified_projection, t_new_index, t_rename_to_member, t_member, t_default, t_projection_index,
    t_projection, t_index;
