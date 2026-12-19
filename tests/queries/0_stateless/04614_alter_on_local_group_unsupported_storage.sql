-- ON LOCAL GROUP must be rejected for storages without local-group settings support
-- instead of silently executing a regular settings ALTER.

DROP TABLE IF EXISTS t_on_local_group_unsupported;
CREATE TABLE t_on_local_group_unsupported (id UInt64) ENGINE = Memory;

ALTER TABLE t_on_local_group_unsupported MODIFY SETTING parts_to_throw_insert = 1 ON LOCAL GROUP; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_on_local_group_unsupported RESET SETTING parts_to_throw_insert ON LOCAL GROUP; -- { serverError NOT_IMPLEMENTED }

-- The rejection comes before any command of the statement runs, so the delete before it is not applied.
-- A `Replicated` database rejects ALTERs of different types in one query even earlier.
INSERT INTO t_on_local_group_unsupported VALUES (0), (1);
ALTER TABLE t_on_local_group_unsupported DELETE WHERE id = 0, MODIFY SETTING parts_to_throw_insert = 1 ON LOCAL GROUP; -- { serverError NOT_IMPLEMENTED, QUERY_IS_PROHIBITED }
SELECT count() FROM t_on_local_group_unsupported;

DROP TABLE t_on_local_group_unsupported;
