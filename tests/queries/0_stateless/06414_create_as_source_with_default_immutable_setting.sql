-- Tags: no-random-merge-tree-settings, no-replicated-database
-- Tag no-random-merge-tree-settings: the test shows the stored settings of the tables
-- Tag no-replicated-database: `CREATE TABLE ... CLONE AS` is not supported in a `Replicated` database

-- A table created with `index_granularity = DEFAULT` stores the concrete value of this immutable setting next to the reset.
-- A copy of it inherits the effective value only, so that its definition does not repeat the setting.
DROP TABLE IF EXISTS src_default;
DROP TABLE IF EXISTS plain_default;
DROP TABLE IF EXISTS cloned_default;
DROP TABLE IF EXISTS keyed_default;

CREATE TABLE src_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = DEFAULT;

CREATE TABLE plain_default AS src_default;
CREATE TABLE cloned_default CLONE AS src_default;
CREATE TABLE keyed_default AS src_default ORDER BY x;

SELECT name, extractAll(create_table_query, 'index_granularity = \\w+')
FROM system.tables WHERE database = currentDatabase() AND name LIKE '%_default' ORDER BY name;

-- A new definition still cannot repeat the setting.
CREATE TABLE dup_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192, index_granularity = 4096; -- { serverError BAD_ARGUMENTS }
CREATE TABLE dup_default (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = DEFAULT, index_granularity = DEFAULT; -- { serverError BAD_ARGUMENTS }

DROP TABLE src_default;
DROP TABLE plain_default;
DROP TABLE cloned_default;
DROP TABLE keyed_default;
