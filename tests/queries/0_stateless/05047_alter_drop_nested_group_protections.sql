-- Regression for https://github.com/ClickHouse/ClickHouse/issues/114481

DROP TABLE IF EXISTS nested_drop_if_exists;

CREATE TABLE nested_drop_if_exists
(
    `n.a` UInt64,
    `n.b` UInt64,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_if_exists VALUES (1, 10, 100);
ALTER TABLE nested_drop_if_exists DROP COLUMN IF EXISTS n;

SELECT name
FROM system.columns
WHERE database = currentDatabase() AND table = 'nested_drop_if_exists'
ORDER BY position;

SELECT * FROM nested_drop_if_exists;
DROP TABLE nested_drop_if_exists;

DROP TABLE IF EXISTS nested_drop_no_shared_offsets;

CREATE TABLE nested_drop_no_shared_offsets
(
    `n.a` UInt64,
    `n.b` UInt64,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x
SETTINGS share_nested_offsets = 0;

INSERT INTO nested_drop_no_shared_offsets VALUES (1, 10, 100);
ALTER TABLE nested_drop_no_shared_offsets DROP COLUMN IF EXISTS n;

SELECT name
FROM system.columns
WHERE database = currentDatabase() AND table = 'nested_drop_no_shared_offsets'
ORDER BY position;

SELECT * FROM nested_drop_no_shared_offsets;
DROP TABLE nested_drop_no_shared_offsets;

DROP TABLE IF EXISTS nested_drop_default_dependency;

CREATE TABLE nested_drop_default_dependency
(
    `n.a` UInt64,
    x UInt64 DEFAULT `n.a`
)
ENGINE = MergeTree
ORDER BY tuple();

SET allow_experimental_analyzer = 0;

ALTER TABLE nested_drop_default_dependency DROP COLUMN n; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE nested_drop_default_dependency DROP COLUMN IF EXISTS n; -- { serverError ILLEGAL_COLUMN }

SET allow_experimental_analyzer = 1;

ALTER TABLE nested_drop_default_dependency DROP COLUMN n; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE nested_drop_default_dependency DROP COLUMN IF EXISTS n; -- { serverError ILLEGAL_COLUMN }
DROP TABLE nested_drop_default_dependency;

DROP TABLE IF EXISTS nested_drop_shadowed_subcolumn_dependency;

CREATE TABLE nested_drop_shadowed_subcolumn_dependency
(
    `attribute.size0` UInt64,
    attribute Array(UInt64),
    dependent UInt64 DEFAULT `attribute.size0`
)
ENGINE = MergeTree
ORDER BY tuple();

ALTER TABLE nested_drop_shadowed_subcolumn_dependency DROP COLUMN attribute;
INSERT INTO nested_drop_shadowed_subcolumn_dependency (`attribute.size0`) VALUES (7);
SELECT `attribute.size0`, dependent FROM nested_drop_shadowed_subcolumn_dependency;
DROP TABLE nested_drop_shadowed_subcolumn_dependency;

DROP VIEW IF EXISTS nested_drop_mv;
DROP TABLE IF EXISTS nested_drop_mv_source;

CREATE TABLE nested_drop_mv_source
(
    `n.a` UInt64,
    `n.b` UInt64,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_mv
ENGINE = Null
AS SELECT `n.a` FROM nested_drop_mv_source;

ALTER TABLE nested_drop_mv_source DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE nested_drop_mv_source DROP COLUMN IF EXISTS n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP VIEW nested_drop_mv;
DROP TABLE nested_drop_mv_source;

DROP TABLE IF EXISTS nested_drop_unfinished_mutation;

CREATE TABLE nested_drop_unfinished_mutation
(
    `n.a` UInt64,
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_unfinished_mutation VALUES (1, 1, 1);
SYSTEM STOP MERGES nested_drop_unfinished_mutation;
ALTER TABLE nested_drop_unfinished_mutation UPDATE c = `n.a` + 1 WHERE 1 SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_unfinished_mutation DROP COLUMN n; -- { serverError BAD_ARGUMENTS }
ALTER TABLE nested_drop_unfinished_mutation DROP COLUMN IF EXISTS n; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_unfinished_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_unfinished_mutation;
DROP TABLE nested_drop_unfinished_mutation;

DROP VIEW IF EXISTS nested_drop_unflattened_mv;
DROP TABLE IF EXISTS nested_drop_unflattened_source;

SET flatten_nested = 0;

CREATE TABLE nested_drop_unflattened_source
(
    n Nested(a UInt64, b UInt64),
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_unflattened_mv
ENGINE = Null
AS SELECT `n.a` FROM nested_drop_unflattened_source;

ALTER TABLE nested_drop_unflattened_source DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP VIEW nested_drop_unflattened_mv;
DROP TABLE nested_drop_unflattened_source;

SET flatten_nested = 1;

DROP TABLE IF EXISTS nested_drop_unfinished_clear;

CREATE TABLE nested_drop_unfinished_clear
(
    `n.a` UInt64,
    `n.b` UInt64,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_unfinished_clear VALUES (1, 10, 100);
SYSTEM STOP MERGES nested_drop_unfinished_clear;
ALTER TABLE nested_drop_unfinished_clear CLEAR COLUMN n SETTINGS alter_sync = 0;

ALTER TABLE nested_drop_unfinished_clear DROP COLUMN `n.a`; -- { serverError BAD_ARGUMENTS }
ALTER TABLE nested_drop_unfinished_clear RENAME COLUMN `n.a` TO `n.c`; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_unfinished_clear'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_unfinished_clear;
DROP TABLE nested_drop_unfinished_clear;

DROP VIEW IF EXISTS nested_drop_unflattened_no_shared_mv;
DROP TABLE IF EXISTS nested_drop_unflattened_no_shared_source;

SET flatten_nested = 0;

CREATE TABLE nested_drop_unflattened_no_shared_source
(
    n Nested(a UInt64, b UInt64),
    x UInt64
)
ENGINE = MergeTree
ORDER BY x
SETTINGS share_nested_offsets = 0;

CREATE MATERIALIZED VIEW nested_drop_unflattened_no_shared_mv
ENGINE = Null
AS SELECT `n.a` FROM nested_drop_unflattened_no_shared_source;

ALTER TABLE nested_drop_unflattened_no_shared_source DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP VIEW nested_drop_unflattened_no_shared_mv;
DROP TABLE nested_drop_unflattened_no_shared_source;

DROP TABLE IF EXISTS nested_drop_unflattened_no_shared_mutation;

CREATE TABLE nested_drop_unflattened_no_shared_mutation
(
    n Nested(a UInt64, b UInt64),
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x
SETTINGS share_nested_offsets = 0;

INSERT INTO nested_drop_unflattened_no_shared_mutation VALUES ([(1, 10)], 1, 1);
SYSTEM STOP MERGES nested_drop_unflattened_no_shared_mutation;
ALTER TABLE nested_drop_unflattened_no_shared_mutation UPDATE c = length(`n.a`) + 1 WHERE 1 SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_unflattened_no_shared_mutation DROP COLUMN n; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_unflattened_no_shared_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_unflattened_no_shared_mutation;
DROP TABLE nested_drop_unflattened_no_shared_mutation;

SET flatten_nested = 1;

DROP VIEW IF EXISTS nested_drop_deep_subcolumn_mv;
DROP TABLE IF EXISTS nested_drop_deep_subcolumn_source;

CREATE TABLE nested_drop_deep_subcolumn_source
(
    `n.a` Tuple(b UInt64),
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_deep_subcolumn_mv
ENGINE = Null
AS SELECT `n.a.b` FROM nested_drop_deep_subcolumn_source;

ALTER TABLE nested_drop_deep_subcolumn_source DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP VIEW nested_drop_deep_subcolumn_mv;
DROP TABLE nested_drop_deep_subcolumn_source;

DROP TABLE IF EXISTS nested_drop_deep_mutation;

CREATE TABLE nested_drop_deep_mutation
(
    `n.a` Tuple(b UInt64),
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_deep_mutation VALUES ((10,), 1, 1);
SYSTEM STOP MERGES nested_drop_deep_mutation;
ALTER TABLE nested_drop_deep_mutation UPDATE c = `n.a.b` + 1 WHERE 1 SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_deep_mutation DROP COLUMN n; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_deep_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_deep_mutation;
DROP TABLE nested_drop_deep_mutation;

DROP TABLE IF EXISTS nested_rename_unflattened_mutation;

SET flatten_nested = 0;

CREATE TABLE nested_rename_unflattened_mutation
(
    n Nested(a UInt64, b UInt64),
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x
SETTINGS share_nested_offsets = 0;

INSERT INTO nested_rename_unflattened_mutation VALUES ([(1, 10)], 1, 1);
SYSTEM STOP MERGES nested_rename_unflattened_mutation;
ALTER TABLE nested_rename_unflattened_mutation UPDATE c = length(`n.a`) + 1 WHERE 1 SETTINGS mutations_sync = 0;

ALTER TABLE nested_rename_unflattened_mutation RENAME COLUMN n TO m; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_rename_unflattened_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_rename_unflattened_mutation;
DROP TABLE nested_rename_unflattened_mutation;

SET enable_json_type = 1;

DROP VIEW IF EXISTS nested_drop_dynamic_json_mv;
DROP TABLE IF EXISTS nested_drop_dynamic_json_source;

CREATE TABLE nested_drop_dynamic_json_source
(
    json JSON,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_dynamic_json_mv
ENGINE = Null
AS SELECT dynamicElement(json.a, 'Int64') AS a FROM nested_drop_dynamic_json_source;

INSERT INTO nested_drop_dynamic_json_source VALUES ('{"a": 42}', 1);

ALTER TABLE nested_drop_dynamic_json_source DROP COLUMN json; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

DROP VIEW nested_drop_dynamic_json_mv;
DROP TABLE nested_drop_dynamic_json_source;

DROP TABLE IF EXISTS nested_drop_dynamic_json_mutation;

CREATE TABLE nested_drop_dynamic_json_mutation
(
    json JSON,
    x UInt64,
    c Int64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_dynamic_json_mutation VALUES ('{"a": 42}', 1, 0);
SYSTEM STOP MERGES nested_drop_dynamic_json_mutation;
ALTER TABLE nested_drop_dynamic_json_mutation
    UPDATE c = dynamicElement(json.a, 'Int64') WHERE 1
    SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_dynamic_json_mutation DROP COLUMN json SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_dynamic_json_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_dynamic_json_mutation;
DROP TABLE nested_drop_dynamic_json_mutation;

-- Dropping a whole Nested group whose removed member has a default referring to another removed member must succeed
DROP TABLE IF EXISTS nested_drop_internal_default_dep;

CREATE TABLE nested_drop_internal_default_dep
(
    `n.a` UInt64,
    `n.b` UInt64 DEFAULT `n.a` + 1,
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

ALTER TABLE nested_drop_internal_default_dep DROP COLUMN n;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'nested_drop_internal_default_dep' ORDER BY name;
DROP TABLE nested_drop_internal_default_dep;

-- Dropping a Nested group whose name also matches a Tuple subcolumn must still protect MV dependencies on the group's columns
DROP VIEW IF EXISTS nested_drop_shadowed_subcolumn_mv;
DROP TABLE IF EXISTS nested_drop_shadowed_subcolumn_src;

CREATE TABLE nested_drop_shadowed_subcolumn_src
(
    `n.a.b` UInt64,
    n Tuple(a UInt64),
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_shadowed_subcolumn_mv
ENGINE = Null
AS SELECT `n.a.b` FROM nested_drop_shadowed_subcolumn_src;

ALTER TABLE nested_drop_shadowed_subcolumn_src DROP COLUMN `n.a`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
INSERT INTO nested_drop_shadowed_subcolumn_src (`n.a.b`, n, x) VALUES (42, (1,), 1);
SELECT `n.a.b`, n, x FROM nested_drop_shadowed_subcolumn_src;

DROP VIEW nested_drop_shadowed_subcolumn_mv;
DROP TABLE nested_drop_shadowed_subcolumn_src;

-- DROP COLUMN IF EXISTS targeting a Tuple subcolumn name (not a physical column or Nested group) must be a no-op even when an MV depends on the parent Tuple
DROP VIEW IF EXISTS nested_drop_if_exists_subcolumn_mv;
DROP TABLE IF EXISTS nested_drop_if_exists_subcolumn_src;

CREATE TABLE nested_drop_if_exists_subcolumn_src
(
    n Tuple(a UInt64),
    x UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE MATERIALIZED VIEW nested_drop_if_exists_subcolumn_mv
ENGINE = Null
AS SELECT n FROM nested_drop_if_exists_subcolumn_src;

ALTER TABLE nested_drop_if_exists_subcolumn_src DROP COLUMN IF EXISTS `n.a`;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'nested_drop_if_exists_subcolumn_src' ORDER BY name;

DROP VIEW nested_drop_if_exists_subcolumn_mv;
DROP TABLE nested_drop_if_exists_subcolumn_src;

-- Unfinished mutation referencing a Nested member via a table-qualified identifier must still block dropping the group
DROP TABLE IF EXISTS nested_drop_qualified_mutation;

CREATE TABLE nested_drop_qualified_mutation
(
    `n.a` UInt64,
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_qualified_mutation VALUES (10, 1, 0);
SYSTEM STOP MERGES nested_drop_qualified_mutation;
ALTER TABLE nested_drop_qualified_mutation
    UPDATE c = nested_drop_qualified_mutation.`n.a` + 1 WHERE nested_drop_qualified_mutation.`n.a` > 0
    SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_qualified_mutation DROP COLUMN n SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_qualified_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_qualified_mutation;
DROP TABLE nested_drop_qualified_mutation;

-- Unfinished mutation reading the whole flattened Nested group (e.g. length(n)) must block dropping the group or a member
SET flatten_nested = 1;
DROP TABLE IF EXISTS nested_drop_whole_group_mutation;

CREATE TABLE nested_drop_whole_group_mutation
(
    n Nested(a UInt64, b UInt64),
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_whole_group_mutation VALUES ([10], [20], 1, 0);
SYSTEM STOP MERGES nested_drop_whole_group_mutation;
ALTER TABLE nested_drop_whole_group_mutation
    UPDATE c = length(n) + 1 WHERE 1
    SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_whole_group_mutation DROP COLUMN n SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE nested_drop_whole_group_mutation DROP COLUMN `n.a` SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_whole_group_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_whole_group_mutation;
DROP TABLE nested_drop_whole_group_mutation;

-- Unfinished mutation referencing a Nested member via a subquery table alias must block dropping the group
DROP TABLE IF EXISTS nested_drop_aliased_subquery_mutation;

CREATE TABLE nested_drop_aliased_subquery_mutation
(
    `n.a` UInt64,
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

INSERT INTO nested_drop_aliased_subquery_mutation VALUES (10, 1, 0);
SYSTEM STOP MERGES nested_drop_aliased_subquery_mutation;
ALTER TABLE nested_drop_aliased_subquery_mutation
    UPDATE c = (SELECT max(q.`n.a`) FROM nested_drop_aliased_subquery_mutation AS q) + 1 WHERE 1
    SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_aliased_subquery_mutation DROP COLUMN n SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_aliased_subquery_mutation'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_aliased_subquery_mutation;
DROP TABLE nested_drop_aliased_subquery_mutation;

-- Unfinished mutation referencing a column with the same suffix on another table via alias must NOT block dropping the current table's group
DROP TABLE IF EXISTS nested_drop_foreign_subquery_dst;
DROP TABLE IF EXISTS nested_drop_foreign_subquery_src;

CREATE TABLE nested_drop_foreign_subquery_dst
(
    `n.a` UInt64,
    x UInt64,
    c UInt64
)
ENGINE = MergeTree
ORDER BY x;

CREATE TABLE nested_drop_foreign_subquery_src
(
    `n.a` UInt64,
    y UInt64
)
ENGINE = MergeTree
ORDER BY y;

INSERT INTO nested_drop_foreign_subquery_dst VALUES (10, 1, 0);
INSERT INTO nested_drop_foreign_subquery_src VALUES (100, 1);
SYSTEM STOP MERGES nested_drop_foreign_subquery_dst;
ALTER TABLE nested_drop_foreign_subquery_dst
    UPDATE c = (SELECT max(s.`n.a`) FROM nested_drop_foreign_subquery_src AS s) + 1 WHERE 1
    SETTINGS mutations_sync = 0;

ALTER TABLE nested_drop_foreign_subquery_dst DROP COLUMN n SETTINGS alter_sync = 0;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'nested_drop_foreign_subquery_dst' ORDER BY position;

KILL MUTATION
WHERE database = currentDatabase() AND table = 'nested_drop_foreign_subquery_dst'
SYNC
FORMAT Null;

SYSTEM START MERGES nested_drop_foreign_subquery_dst;
DROP TABLE nested_drop_foreign_subquery_dst;
DROP TABLE nested_drop_foreign_subquery_src;

-- CLEAR COLUMN of a Nested group must respect alter_column_secondary_index_mode = 'throw' for explicit secondary indices on member columns
DROP TABLE IF EXISTS nested_clear_secondary_index;

CREATE TABLE nested_clear_secondary_index
(
    `n.a` UInt64,
    `n.b` UInt64,
    x UInt64,
    INDEX idx_na `n.a` TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY x
SETTINGS alter_column_secondary_index_mode = 'throw';

INSERT INTO nested_clear_secondary_index VALUES (1, 2, 3);
ALTER TABLE nested_clear_secondary_index CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE nested_clear_secondary_index;

-- CLEAR COLUMN of an unflattened Nested column must respect alter_column_secondary_index_mode = 'throw' for explicit secondary indices on subcolumns
SET flatten_nested = 0;
DROP TABLE IF EXISTS nested_clear_unflattened_secondary_index;

CREATE TABLE nested_clear_unflattened_secondary_index
(
    n Nested(a UInt64, b UInt64),
    x UInt64,
    INDEX idx_na `n.a` TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY x
SETTINGS alter_column_secondary_index_mode = 'throw';

INSERT INTO nested_clear_unflattened_secondary_index VALUES ([(1, 2)], 1);
ALTER TABLE nested_clear_unflattened_secondary_index CLEAR COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE nested_clear_unflattened_secondary_index;
SET flatten_nested = 1;
