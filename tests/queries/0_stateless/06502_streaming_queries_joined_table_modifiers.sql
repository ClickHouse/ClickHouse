-- Tags: no-parallel-replicas

-- A `STREAM` read of a joined table must not use the `SAMPLE` and `FINAL` of the left-most table.
-- https://github.com/ClickHouse/ClickHouse/issues/147467

SET enable_streaming_queries = 1;

CREATE TABLE a (id UInt8) ENGINE = ReplacingMergeTree ORDER BY id SAMPLE BY id;
CREATE TABLE b (id UInt8, v UInt8) ENGINE = ReplacingMergeTree ORDER BY id SAMPLE BY id;
CREATE TABLE c (id UInt8) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES b;

INSERT INTO a VALUES (0), (200);
INSERT INTO b VALUES (0, 1), (200, 1), (201, 1);
INSERT INTO b VALUES (0, 2);
INSERT INTO c VALUES (0);

SELECT 'b: all rows, sampled, final';
SELECT count() FROM b;
SELECT count() FROM b SAMPLE 1/2;
SELECT count() FROM b FINAL;

SELECT 'SAMPLE of the left-most table';
SELECT count() FROM a SAMPLE 1/2 CROSS JOIN b;
SELECT count() FROM a SAMPLE 1/2 CROSS JOIN b STREAM BOUNDED;
SELECT count() FROM a SAMPLE 1/2 OFFSET 1/2 CROSS JOIN b STREAM BOUNDED;
SELECT count() FROM a SAMPLE 1/2 CROSS JOIN b STREAM BOUNDED UNORDERED;

SELECT 'SAMPLE of the left-most table, the joined table has no sampling key';
SELECT count() FROM a SAMPLE 1/2 CROSS JOIN c STREAM BOUNDED;

SELECT 'FINAL of the left-most table';
SELECT count() FROM a FINAL CROSS JOIN b;
SELECT count() FROM a FINAL CROSS JOIN b STREAM BOUNDED;
SELECT count() FROM a FINAL CROSS JOIN c CROSS JOIN b STREAM BOUNDED;

SELECT 'FINAL of the left-most table is applied to all joined tables, but not to a stream';
SELECT count() FROM a FINAL CROSS JOIN b SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;
SELECT count() FROM a FINAL CROSS JOIN b STREAM BOUNDED SETTINGS analyzer_compatibility_apply_final_to_all_joined_tables = 1;

SELECT 'The setting final is not applied to a stream';
SELECT count() FROM b STREAM BOUNDED SETTINGS final = 1;

DROP TABLE a;
DROP TABLE b;
DROP TABLE c;
