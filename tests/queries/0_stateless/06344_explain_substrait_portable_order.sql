-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

-- `SubstraitType::hasPortableOrder` (src/Processors/QueryPlan/Substrait/SubstraitTypes.cpp) decides which types
-- may become a sort key: a key whose order is engine specific blocks the plan with NOT_IMPLEMENTED
-- (docs/reference/statements/explain.mdx, "EXPLAIN SUBSTRAIT"; 05842 covers UUID and Array that way).
-- The unsigned integers of the `extension:io.substrait:unsigned_integers` extension and fp32 are ordered the
-- same way by every engine, so a sort on them is serialized instead.

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_portable_order;
CREATE TABLE t_substrait_portable_order (k Int64, n8 UInt8, n16 UInt16, n32 UInt32, n64 UInt64, f32 Float32)
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_portable_order VALUES (1, 1, 1, 1, 1, 1);

SELECT
    -- the four unsigned keys are declared as extension types,
    JSON_QUERY(explain, '$.extensions[*].extensionType.name'),
    -- the fp32 key gets the leading `is_nan` key that keeps the ClickHouse placement of NaN,
    JSON_QUERY(explain, '$.extensions[*].extensionFunction.name'),
    -- so the sort rel carries six sort fields: the five keys and the `is_nan` key.
    countSubstrings(explain, 'SORT_DIRECTION_ASC_NULLS_LAST')
FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_portable_order ORDER BY n8, n16, n32, n64, f32);

DROP TABLE t_substrait_portable_order;
