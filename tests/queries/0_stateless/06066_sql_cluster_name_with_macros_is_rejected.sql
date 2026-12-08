-- A cluster is looked up with macros expanded in its name, while a SQL cluster is stored and installed under the name
-- as it is written. A SQL cluster named `c_{replica}` could not be found by its own name, and `DROP CLUSTER` removed
-- its metadata but left it in `system.clusters`. Such names are rejected, with and without a configured macro.

CREATE CLUSTER `c_06066_{replica}` (SHARD (host = '127.0.0.1', port = 9000)); -- { serverError BAD_ARGUMENTS }
CREATE CLUSTER IF NOT EXISTS `c_06066_{replica}` (SHARD (host = '127.0.0.1', port = 9000)); -- { serverError BAD_ARGUMENTS }
CREATE CLUSTER `c_06066_{no_such_macro}` (SHARD (host = '127.0.0.1', port = 9000)); -- { serverError BAD_ARGUMENTS }

ALTER CLUSTER `c_06066_{replica}` (SHARD (host = '127.0.0.1', port = 9000)); -- { serverError BAD_ARGUMENTS }
ALTER CLUSTER IF EXISTS `c_06066_{no_such_macro}` (SHARD (host = '127.0.0.1', port = 9000)); -- { serverError BAD_ARGUMENTS }

-- `DROP CLUSTER` does not expand macros in the name either.
DROP CLUSTER `c_06066_{no_such_macro}`; -- { serverError CLUSTER_DOESNT_EXIST }
DROP CLUSTER IF EXISTS `c_06066_{no_such_macro}`;
DROP CLUSTER IF EXISTS `c_06066_{replica}`;

SELECT count() FROM system.clusters WHERE startsWith(cluster, 'c_06066_');
