-- A column whose subcolumn is used in a key or a skip index is read as that subcolumn by the server itself
-- (`FINAL`, merges, `MATERIALIZE INDEX`), so it must not be stored with automatic `LowCardinality` serialization.

SET allow_experimental_statistics = 1;
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_auto_lc_key_subcolumn;

CREATE TABLE t_auto_lc_key_subcolumn
(
    id UInt64,
    s String STATISTICS(uniq),
    t String STATISTICS(uniq),
    u String STATISTICS(uniq),
    INDEX idx_t t.size TYPE minmax
)
ENGINE = ReplacingMergeTree
ORDER BY (s.size, id)
SETTINGS max_uniq_number_for_low_cardinality = 100, min_bytes_for_wide_part = 0;

INSERT INTO t_auto_lc_key_subcolumn SELECT number, 'a_' || toString(number % 10), 'b_' || toString(number % 10), 'c_' || toString(number % 10) FROM numbers(1000);
INSERT INTO t_auto_lc_key_subcolumn SELECT number, 'a_' || toString(number % 10), 'b_' || toString(number % 10), 'c_' || toString(number % 10) FROM numbers(1000);

SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_key_subcolumn' AND active AND column IN ('s', 't', 'u')
GROUP BY column, serialization_kind ORDER BY column;

SELECT count(), uniqExact(s) FROM t_auto_lc_key_subcolumn FINAL;

OPTIMIZE TABLE t_auto_lc_key_subcolumn FINAL;

SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_key_subcolumn' AND active AND column IN ('s', 't', 'u')
ORDER BY column;

ALTER TABLE t_auto_lc_key_subcolumn MATERIALIZE INDEX idx_t SETTINGS mutations_sync = 2;
SELECT count(), uniqExact(s), uniqExact(t), uniqExact(u) FROM t_auto_lc_key_subcolumn FINAL;

DROP TABLE t_auto_lc_key_subcolumn;
