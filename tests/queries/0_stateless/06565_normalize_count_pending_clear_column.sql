-- `count` without arguments reads the cheapest stored column, so `count(i)` must keep its argument
-- while a pending `CLEAR COLUMN` makes the reader evaluate the default expression of another column.

SET enable_analyzer = 1;
SET optimize_normalize_count_variants = 1;
SET optimize_trivial_count_query = 0;
SET optimize_use_projections = 0;
SET mutations_sync = 0, alter_sync = 0;
SET apply_mutations_on_fly = 0, apply_patch_parts = 0;

DROP TABLE IF EXISTS count_clear_other;
CREATE TABLE count_clear_other
(
    i UInt64,
    s UInt8 DEFAULT intDiv(i, i - i)
)
ENGINE = ReplacingMergeTree ORDER BY i
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES count_clear_other;
INSERT INTO count_clear_other (i, s) SELECT cityHash64(number), 0 FROM numbers(1000);
ALTER TABLE count_clear_other CLEAR COLUMN s IN PARTITION tuple();

SELECT countIf(explain LIKE '%COLUMN id:%column_name: i,%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT count(i) FROM count_clear_other FINAL);
SELECT count(i) FROM count_clear_other FINAL;
SELECT count(i) FROM count_clear_other FINAL SETTINGS optimize_normalize_count_variants = 0;

DROP TABLE count_clear_other;
