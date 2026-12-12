-- `input` passed to `remote` as the `database` or `db` key of a named collection is rejected in RETURNING.
-- The collection does not exist: `input` is rejected before the table function is resolved.
DROP TABLE IF EXISTS t_returning_remote_input;
SET async_insert = 0;

DROP TABLE IF EXISTS t_returning_remote_input;
CREATE TABLE t_returning_remote_input (x UInt64) ENGINE = Memory;

INSERT INTO t_returning_remote_input RETURNING (SELECT * FROM remote(missing_collection, database = input('x UInt64')) LIMIT 1) SELECT 1; -- { serverError INVALID_USAGE_OF_INPUT }
INSERT INTO t_returning_remote_input RETURNING (SELECT * FROM remote(missing_collection, db = input('x UInt64')) LIMIT 1) SELECT 1; -- { serverError INVALID_USAGE_OF_INPUT }
SELECT count() FROM t_returning_remote_input;

DROP TABLE t_returning_remote_input;
