-- https://github.com/ClickHouse/ClickHouse/issues/142654
-- `uniq_v2` on a `LowCardinality` column counts only the values the rows use, not every key of the dictionary.

SET allow_statistics = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_uniq_v2_lc;

CREATE TABLE t_uniq_v2_lc
(
    id UInt64,
    s LowCardinality(String) STATISTICS(uniq_v2),
    ns LowCardinality(Nullable(String)) STATISTICS(uniq_v2)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_uniq_v2_lc VALUES (1, 'a', 'a'), (2, 'b', NULL), (3, 'c', 'c');

SELECT 'insert', column, estimates.cardinality FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_uniq_v2_lc' AND active AND column IN ('s', 'ns') ORDER BY column;

ALTER TABLE t_uniq_v2_lc DELETE WHERE s != 'a';

SELECT 'delete', column, estimates.cardinality FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_uniq_v2_lc' AND active AND column IN ('s', 'ns') ORDER BY column;

DROP TABLE t_uniq_v2_lc;
