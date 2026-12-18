-- https://github.com/ClickHouse/ClickHouse/issues/142654
-- `uniq` and `uniq_v2` on a `LowCardinality` column count only the values the rows use, not every key of the dictionary.

SET allow_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_uniq_v2_lc;

CREATE TABLE t_uniq_v2_lc
(
    id UInt64,
    s LowCardinality(String) STATISTICS(uniq_v2),
    ns LowCardinality(Nullable(String)) STATISTICS(uniq_v2),
    u LowCardinality(String) STATISTICS(uniq)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, auto_statistics_types = '';

INSERT INTO t_uniq_v2_lc VALUES (1, 'a', 'a', 'a'), (2, 'b', NULL, 'b'), (3, 'c', 'c', 'c');

SELECT 'insert', column, estimates.cardinality FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_uniq_v2_lc' AND active AND column IN ('s', 'ns', 'u') ORDER BY column;

ALTER TABLE t_uniq_v2_lc DELETE WHERE s != 'a';

SELECT 'delete', column, estimates.cardinality FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_uniq_v2_lc' AND active AND column IN ('s', 'ns', 'u') ORDER BY column;

DROP TABLE t_uniq_v2_lc;
