-- A read computes the missing columns from their `DEFAULT` after `PREWHERE` dropped rows. A plan document does not say when
-- the condition of a read runs, so the export refuses a default that depends on the rows of the read.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;
SET query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS default_merge;
DROP TABLE IF EXISTS default_values;
CREATE TABLE default_values (x UInt64) ENGINE = ReplacingMergeTree ORDER BY x;
INSERT INTO default_values SELECT number FROM numbers(5);
ALTER TABLE default_values ADD COLUMN row_number UInt64 DEFAULT rowNumberInAllBlocks(), ADD COLUMN twice UInt64 DEFAULT x * 2;
-- The columns of this table have no defaults, and the ones of `default_values` have.
CREATE TABLE default_merge (x UInt64, row_number UInt64, twice UInt64) ENGINE = Merge(currentDatabase(), '^default_values$');

EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values FINAL PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_merge PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }

SELECT 'a default that depends only on the row';
EXPLAIN plan_document = 1 SELECT x, twice FROM default_values PREWHERE x > 2;
EXPLAIN plan_document = 1 SELECT x, twice FROM default_merge PREWHERE x > 2;

SELECT 'no part needs the default';
OPTIMIZE TABLE default_values FINAL;
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values PREWHERE x > 2;

DROP TABLE default_merge;
DROP TABLE default_values;
