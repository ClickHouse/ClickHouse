-- A correlated subquery over an ALIAS column is not supported in PREWHERE and in table filters, and must not be a LOGICAL_ERROR.

CREATE TABLE t (u64 UInt64, a DateTime('UTC') ALIAS toDateTime(u64, 'UTC')) ENGINE = MergeTree ORDER BY u64;
INSERT INTO t SELECT number FROM numbers(10);

SELECT count() FROM t PREWHERE (SELECT a > 1 FROM numbers(1)); -- { serverError ILLEGAL_PREWHERE }
SELECT count() FROM t PREWHERE EXISTS (SELECT 1 FROM numbers(3) WHERE number = toUInt64(a)); -- { serverError ILLEGAL_PREWHERE }

SELECT count() FROM t SETTINGS additional_table_filters = {'t': '(SELECT a > 1 FROM numbers(1))'}; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM t SETTINGS additional_table_filters = {'t': 'EXISTS (SELECT 1 FROM numbers(3) WHERE number = toUInt64(a))'}; -- { serverError NOT_IMPLEMENTED }

CREATE ROW POLICY p ON t USING (SELECT a > 1 FROM numbers(1)) TO ALL;
SELECT count() FROM t; -- { serverError NOT_IMPLEMENTED }
DROP ROW POLICY p ON t;

CREATE ROW POLICY p ON t USING EXISTS (SELECT 1 FROM numbers(3) WHERE number = toUInt64(a)) TO ALL;
SELECT count() FROM t; -- { serverError NOT_IMPLEMENTED }
DROP ROW POLICY p ON t;

DROP TABLE t;
