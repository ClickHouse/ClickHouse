-- A subcolumn used as a merging parameter (here the version column of `ReplacingMergeTree`) is read by merges
-- and by `FINAL` from the source parts, so its parent column must not be stored with automatic `LowCardinality`
-- serialization: the substreams of the declared type do not exist in an encoded part.

SET allow_experimental_statistics = 1, materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_auto_lc_version_subcolumn;

CREATE TABLE t_auto_lc_version_subcolumn (id UInt64, s String STATISTICS(uniq))
ENGINE = ReplacingMergeTree(s.size) ORDER BY id
SETTINGS max_uniq_number_for_low_cardinality = 1000, min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_auto_lc_version_subcolumn SELECT number % 100, 'v' || toString(number % 5) FROM numbers(1000);
INSERT INTO t_auto_lc_version_subcolumn SELECT number % 100, 'vv' || toString(number % 5) FROM numbers(1000);

SELECT DISTINCT serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_version_subcolumn' AND active AND column = 's';

SELECT count(), uniqExact(s), min(length(s)) FROM t_auto_lc_version_subcolumn FINAL;

OPTIMIZE TABLE t_auto_lc_version_subcolumn FINAL;

SELECT count(), uniqExact(s), min(length(s)) FROM t_auto_lc_version_subcolumn;

SELECT DISTINCT serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_version_subcolumn' AND active AND column = 's';

DROP TABLE t_auto_lc_version_subcolumn;
