-- The rule is in `06492_alter_stored_expression_reads_another_column`. Here the name is an alias or stands behind a constant condition,
-- its meaning depends on a type, or `*` or `COLUMNS` selects the column.

-- Decides which one an `INSERT` reads if a name can mean two columns.
SET analyzer_compatibility_prefer_alias_over_subcolumn = 0;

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
CREATE TABLE t_matcher_commit_order (id UInt64, open UInt64, secret UInt64, PROJECTION p INDEX COLUMNS('^open') APPLY (negate) TYPE commit_order)
ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, allow_commit_order_projection = 1;
ALTER TABLE t_matcher_commit_order RENAME COLUMN secret TO open_secret; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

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

DROP TABLE t_type_from_matcher_apply, t_type_from_matcher_lambda, t_type_from_matcher, t_type_in_matcher_lambda, t_type_in_matcher_alias,
    t_type_in_matcher, t_type_of_two, t_type_of_alias_nested, t_type_of_alias_default, t_type_of_alias, t_alias_order_by, t_alias_field,
    t_alias_cycle_tuple, t_alias_cycle_order_by, t_alias_cycle, t_function_name, t_alias_same_alter, t_alias_in_order_by,
    t_alias_in_expression, t_alias_in_lambda, t_alias_around, t_dotted_alias, t_alias_column, t_alias_default, t_hidden_new_ttl,
    t_hidden_new_check, t_hidden_new_default, t_hidden_new_field, t_hidden_new_projection, t_hidden_new_index, t_lost_check, t_lost_assume,
    t_lost_ttl, t_lost_projection, t_lost_index, t_lost_not_alias, t_lost_field, t_lost_default, t_position_projection, t_position_default,
    t_position_index, t_position_matcher_check, t_position_matcher, t_matcher_check, t_matcher_commit_order, t_matcher_projection_index, t_matcher_kind,
    t_matcher_in_matcher, t_matcher_apply, t_matcher_replace, t_matcher_except, t_matcher_rename;
