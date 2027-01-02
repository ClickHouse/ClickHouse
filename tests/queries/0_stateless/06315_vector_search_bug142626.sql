-- Tags: no-fasttest, no-ordinary-database

-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/142626
--
-- Before the fix, `ALTER TABLE ... CLEAR COLUMN v` on a column with a `Quantized(...)` codec
-- silently stored the type default `[]` on every row (the mutation's constant-column write
-- path bypassed the codec's dimension check). Any subsequent merge then read the length-0
-- value row-by-row through `SerializationQuantizedVector::encodeCodes` and threw
-- `SIZES_OF_ARRAYS_DONT_MATCH`, permanently blocking `OPTIMIZE FINAL` and background merges.
--
-- After the fix, the `CLEAR COLUMN` is rejected up front at ALTER time with
-- `ALTER_OF_COLUMN_IS_FORBIDDEN`, matching how the existing guard already rejects
-- `MODIFY COLUMN` on Quantized columns. The table is never left in an unmergeable state.

SET enable_parallel_replicas = 0;
SET enable_quantized_codec = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt32, v Array(Float32) CODEC(Quantized('int8', 4)))
ENGINE = MergeTree ORDER BY id;

INSERT INTO tab VALUES (1, [1, 2, 3, 4]);

-- Rejected at ALTER time; no mutation is scheduled, the table stays usable.
ALTER TABLE tab CLEAR COLUMN v; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Pre-CLEAR data is intact; a follow-up INSERT and OPTIMIZE FINAL both succeed.
INSERT INTO tab VALUES (2, [5, 6, 7, 8]);
OPTIMIZE TABLE tab FINAL;

SELECT id, v FROM tab ORDER BY id;

DROP TABLE tab;
