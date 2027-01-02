-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: `SharedMergeTree` rejects a table on the right of `IN` in a TTL expression at
-- CREATE and ALTER even with `allow_suspicious_ttl_expressions`, so such a definition cannot be produced there.

-- The rejection of a `GROUP BY ... SET` assignment that needs a set no TTL merge can build is covered by
-- `05240_ttl_group_by_set_in_operator`; this test covers definitions that bypass it.

-- A definition stored before this check existed still loads and still accepts writes, and fails only where
-- it would execute. `allow_suspicious_ttl_expressions` is the only way to produce one now.
SET allow_suspicious_ttl_expressions = 1;
CREATE TABLE ttl_stored (d DateTime, v UInt64, r UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET r = toUInt64(max(v) IN system.one)
    SETTINGS merge_with_ttl_timeout = 100000;
CREATE TABLE ttl_stored_lambda (d DateTime, v UInt64, r UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET r = toUInt64(arrayExists(x -> x IN system.one, [max(v)]))
    SETTINGS merge_with_ttl_timeout = 100000;
SET allow_suspicious_ttl_expressions = 0;

INSERT INTO ttl_stored VALUES ('2020-01-01 00:00:00', 100, 0);
SELECT count() FROM ttl_stored;
OPTIMIZE TABLE ttl_stored FINAL; -- { serverError BAD_ARGUMENTS }
DETACH TABLE ttl_stored;
ATTACH TABLE ttl_stored;
SELECT count() FROM ttl_stored;
OPTIMIZE TABLE ttl_stored FINAL; -- { serverError BAD_ARGUMENTS }
ALTER TABLE ttl_stored MODIFY TTL d + INTERVAL 1 SECOND GROUP BY d SET v = max(v), r = toUInt64(max(v) IN (100, 200));
OPTIMIZE TABLE ttl_stored FINAL;
SELECT v, r FROM ttl_stored;

INSERT INTO ttl_stored_lambda VALUES ('2020-01-01 00:00:00', 100, 0);
OPTIMIZE TABLE ttl_stored_lambda FINAL; -- { serverError BAD_ARGUMENTS }
DETACH TABLE ttl_stored_lambda;
ATTACH TABLE ttl_stored_lambda;
OPTIMIZE TABLE ttl_stored_lambda FINAL; -- { serverError BAD_ARGUMENTS }

-- A merge that processes TTL but aggregates nothing for the offending rule keeps succeeding: the part
-- predates the rule, so the merge is forced to recalculate TTLs, and no row is expired.
CREATE TABLE ttl_future (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    SETTINGS merge_with_ttl_timeout = 100000;
INSERT INTO ttl_future VALUES ('2099-01-01 00:00:00', 100);
SET allow_suspicious_ttl_expressions = 1, materialize_ttl_after_modify = 0;
ALTER TABLE ttl_future MODIFY TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) IN system.one);
SET allow_suspicious_ttl_expressions = 0, materialize_ttl_after_modify = 1;
OPTIMIZE TABLE ttl_future FINAL;
SELECT v FROM ttl_future;

DROP TABLE ttl_future;
DROP TABLE ttl_stored_lambda;
DROP TABLE ttl_stored;
