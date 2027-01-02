-- Subcolumns of a column added by `ALTER` whose `DEFAULT` depends on a deduplicated `String` column.

SET deduplicate_strings_on_read = 1, deduplicate_strings_on_read_min_compression_ratio = 0, deduplicate_strings_on_read_unconditionally = 0;
SET use_columns_cache = 0, optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS t_dedup_default_wide;
DROP TABLE IF EXISTS t_dedup_default_compact;

CREATE TABLE t_dedup_default_wide (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_dedup_default_compact (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_dedup_default_wide SELECT 'abc' FROM numbers(10);
INSERT INTO t_dedup_default_compact SELECT 'abc' FROM numbers(10);

ALTER TABLE t_dedup_default_wide ADD COLUMN d String DEFAULT concat(s, 'x'), ADD COLUMN n Nullable(String) DEFAULT nullIf(s, 'abc'), ADD COLUMN a Array(String) DEFAULT [s, s], ADD COLUMN tp Tuple(x String) DEFAULT tuple(s);
ALTER TABLE t_dedup_default_compact ADD COLUMN d String DEFAULT concat(s, 'x'), ADD COLUMN n Nullable(String) DEFAULT nullIf(s, 'abc'), ADD COLUMN a Array(String) DEFAULT [s, s], ADD COLUMN tp Tuple(x String) DEFAULT tuple(s);

SELECT sum(length(d)) FROM t_dedup_default_wide PREWHERE match(s, '^[a-z]+$');
SELECT countIf(isNull(n)) FROM t_dedup_default_wide PREWHERE match(s, '^[a-z]+$');
SELECT sum(length(a)) FROM t_dedup_default_wide PREWHERE match(s, '^[a-z]+$');
SELECT sum(length(tp.x)) FROM t_dedup_default_wide PREWHERE match(s, '^[a-z]+$');

SELECT sum(length(d)) FROM t_dedup_default_compact PREWHERE match(s, '^[a-z]+$');
SELECT countIf(isNull(n)) FROM t_dedup_default_compact PREWHERE match(s, '^[a-z]+$');
SELECT sum(length(a)) FROM t_dedup_default_compact PREWHERE match(s, '^[a-z]+$');
SELECT sum(length(tp.x)) FROM t_dedup_default_compact PREWHERE match(s, '^[a-z]+$');

DROP TABLE t_dedup_default_wide;
DROP TABLE t_dedup_default_compact;
