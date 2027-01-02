-- The loading dependencies of a CREATE query are collected by
-- DDLLoadingDependencyVisitor::extractTableNameFromArgument, which reads the name of the referenced
-- dictionary or table from the argument of the Dictionary table engine and from the first argument of
-- a dict*/joinGet call. That name is a `String` by the specification of the functions
-- (docs/reference/functions/regular-functions/ext-dict-functions.mdx: "dict_name - Name of the
-- dictionary. String") and a single dictionary name for the engine
-- (docs/reference/engines/table-engines/special/dictionary.mdx: "engine = Dictionary(%dictionary_name%)").
-- The contract of the collector for everything else is in its first comment: "Just ignore incorrect
-- arguments, proper exception will be thrown later". So an argument that is missing, that is not a
-- string, or that is not a valid [database.]table name must add no dependency and must leave the
-- create query to fail where it would fail anyway, with the error of that place.

DROP TABLE IF EXISTS t_dict_dep;
DROP DICTIONARY IF EXISTS dict_dep;

-- The engine has no argument at all: there is no name to read, the engine reports its arity.
CREATE TABLE t_no_argument (x UInt64) ENGINE = Dictionary; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A column TTL expression may read an expiration time from a dictionary, so it is walked for
-- dependencies too. Here the name of the inner call is a number, not a string.
CREATE TABLE t_name_not_a_string (k UInt64, v UInt64 TTL dictGet(dictGet(42, 'v', 1), 'v', 1))
ENGINE = MergeTree ORDER BY k; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A string, but not a name: a dictionary name has at most one dot, this one has two.
CREATE TABLE t_name_with_two_dots (k UInt64, v UInt64 TTL dictGet(dictGet('a.b.c', 'v', 1), 'v', 1))
ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }

-- An identifier of three parts is not a [database.]table name either, so it stays a column reference.
CREATE TABLE t_identifier_of_three_parts (k UInt64, v UInt64 TTL dictGet(a.b.c, 'v', 1))
ENGINE = MergeTree ORDER BY k; -- { serverError UNKNOWN_IDENTIFIER }

-- A valid name in the same place is recorded: the table that reads a dictionary is loaded after it.
CREATE DICTIONARY dict_dep (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_dict_dep (k UInt64, v String) ENGINE = Dictionary(dict_dep);
SELECT loading_dependencies_table FROM system.tables
WHERE database = currentDatabase() AND name = 't_dict_dep';

DROP TABLE t_dict_dep;
DROP DICTIONARY dict_dep;
