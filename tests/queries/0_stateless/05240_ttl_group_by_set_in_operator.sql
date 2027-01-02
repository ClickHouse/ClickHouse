-- A `GROUP BY ... SET` assignment whose `IN` needs a set built from a subquery or from a table read is
-- rejected at DDL time: nothing on the TTL path builds such a set, so the assignment could only fail on
-- every TTL merge of a part with expired rows.
-- The table on the right of `IN` is database-qualified because an unqualified name in a TTL expression is
-- resolved against `default` and not against the current database, independently of this check.
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) IN system.one); -- { serverError BAD_ARGUMENTS }
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) IN (SELECT 1)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) GLOBAL IN (SELECT 1)); -- { serverError BAD_ARGUMENTS }
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) NOT IN (SELECT 1)); -- { serverError BAD_ARGUMENTS }
-- The `IN` may sit inside a lambda body, where the set is registered while the captured body is built.
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(arrayExists(x -> x IN system.one, [max(v)])); -- { serverError BAD_ARGUMENTS }
-- `EXISTS` becomes `in(1, (SELECT ... LIMIT 1))` during normalization, after any check on the written AST.
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v)) + toUInt64(EXISTS (SELECT 1)); -- { serverError BAD_ARGUMENTS }
-- An `IN` under `indexHint` is rejected too: the hint's argument is analysed into a separate DAG that
-- shares the prepared-set register, while the executable node drops its arguments and returns a constant,
-- so the set is registered but never evaluated. The sibling key guards reject the same spelling.
CREATE TABLE ttl_bad (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v)) + toUInt64(indexHint(v IN system.one)); -- { serverError BAD_ARGUMENTS }

-- A literal set is complete at analysis time and keeps working. `r` is the oracle: `max(v)` is 109 in the
-- first group and 201 in the second, so an empty or unevaluated set could not produce the pair (1, 0).
CREATE TABLE ttl_lit (d DateTime, v UInt64, r UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND GROUP BY d SET v = max(v), r = toUInt64(max(v) IN (109, 200))
    SETTINGS merge_with_ttl_timeout = 100000;
INSERT INTO ttl_lit VALUES ('2020-01-01 00:00:00', 9, 0), ('2020-01-01 00:00:00', 109, 0),
                           ('2020-01-01 00:00:01', 1, 0), ('2020-01-01 00:00:01', 201, 0);
OPTIMIZE TABLE ttl_lit FINAL;
SELECT count() FROM ttl_lit;
SELECT v, r FROM ttl_lit ORDER BY d;

ALTER TABLE ttl_lit MODIFY TTL d + INTERVAL 1 SECOND GROUP BY d SET v = toUInt64(max(v) IN system.one); -- { serverError BAD_ARGUMENTS }

-- The TTL `DELETE WHERE` predicate is a different case and must keep working: its sets are collected by
-- `TTLTransform` and built by the merge and by the INSERT path.
CREATE TABLE ttl_del (d DateTime, v UInt64) ENGINE = MergeTree ORDER BY d
    TTL d + INTERVAL 1 SECOND DELETE WHERE v IN (SELECT 100)
    SETTINGS merge_with_ttl_timeout = 100000;
INSERT INTO ttl_del VALUES ('2020-01-01 00:00:00', 100), ('2020-01-01 00:00:00', 101);
OPTIMIZE TABLE ttl_del FINAL;
SELECT v FROM ttl_del;

DROP TABLE ttl_del;
DROP TABLE ttl_lit;
