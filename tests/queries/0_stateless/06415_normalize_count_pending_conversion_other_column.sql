-- `count` without arguments reads the cheapest stored column, so `count(i)` must keep its argument
-- while another column has a pending type conversion that throws, even when the mutations
-- snapshot omits the conversion because both mutation application settings are disabled.

SET enable_analyzer = 1;
SET optimize_normalize_count_variants = 1;
SET optimize_trivial_count_query = 0;
SET optimize_use_projections = 0;
SET apply_mutations_on_fly = 0, apply_patch_parts = 0;

DROP TABLE IF EXISTS count_conversion;
CREATE TABLE count_conversion (i UInt64, s String)
ENGINE = ReplacingMergeTree ORDER BY i
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES count_conversion;
INSERT INTO count_conversion SELECT cityHash64(number), 'bad' FROM numbers(1000);
ALTER TABLE count_conversion MODIFY COLUMN s UInt8 SETTINGS alter_sync = 0;

SELECT countIf(explain LIKE '%COLUMN id:%column_name: i,%') > 0
FROM (EXPLAIN QUERY TREE run_passes = 1 SELECT count(i) FROM count_conversion FINAL);
SELECT count(i) FROM count_conversion FINAL;
SELECT count(i) FROM count_conversion;
SELECT count(i) FROM count_conversion SETTINGS optimize_normalize_count_variants = 0;

DROP TABLE count_conversion;
