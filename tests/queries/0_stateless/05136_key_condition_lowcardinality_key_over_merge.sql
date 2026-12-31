-- Regression test for a LOGICAL_ERROR ("Arguments of 'minus'/'plus' have incorrect data types",
-- and "Bad cast" for the CAST-wrapped variants) during primary-key index analysis when a monotonic
-- function chain is applied over a LowCardinality key column exposed through a Merge table whose
-- header declares the plain type. KeyCondition executed the chain on the raw LowCardinality index
-- column while the chain was built against the recursively stripped key type.
--
-- The exception itself is fixed by https://github.com/ClickHouse/ClickHouse/pull/111050, which
-- normalizes the chain's input type inside applyMonotonicFunctionsChainToRange; every statement
-- below passes on master. This test pins that behaviour for the four ways the chain is reached -
-- the cached-column path, the sparse constant-coordinate path, the explicit-field path in
-- both LowCardinality directions, and two-link chains whose intermediate result type re-introduces
-- LowCardinality - because a mismatch on any of them is silent until it throws.

SET allow_suspicious_low_cardinality_types = 1;
-- The sparse (lightweight) primary-key analysis overload is selected by this setting, which the
-- test runner randomizes; pin it so the sparse cases below always exercise that implementation.
SET use_lightweight_primary_key_index_analysis = 1;

DROP TABLE IF EXISTS t_05136_lc;
DROP TABLE IF EXISTS t_05136_plain;
DROP TABLE IF EXISTS t_05136_merge;

-- The granule assertions below are layout-dependent, and the runner randomizes `index_granularity`
-- (1..65536) and `index_granularity_bytes`. An explicit per-DDL SETTINGS clause wins over that
-- injection (`ClientBase::addMergeTreeSettings` only adds a setting the CREATE does not already
-- carry), so pin both here instead of opting the whole test out of randomization.
-- `min_bytes_for_wide_part = 0` keeps the CREATE quiet: with `index_granularity_bytes = 0` the
-- wide-part thresholds are unreachable, so a nonzero one only earns a warning on stderr.
-- The `Granules:` oracles below count primary-key pruning nodes; the implicit min-max index that
-- `add_minmax_index_for_numeric_columns` adds on `k` would contribute a skip-index node of its own,
-- so opt out of it - this test is about `KeyCondition` over the primary key.
CREATE TABLE t_05136_lc (k LowCardinality(UInt32), v String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_05136_plain (k UInt32, v String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_05136_lc SELECT number, toString(number) FROM numbers(100000);
INSERT INTO t_05136_plain SELECT number, toString(number) FROM numbers(100000);

-- Merge header declares the plain type; sources mix LowCardinality and plain key columns.
CREATE TABLE t_05136_merge (k UInt32, v String)
    ENGINE = Merge(currentDatabase(), 't_05136_lc|t_05136_plain');

-- minus over the LowCardinality key inside KeyCondition (previously threw a LOGICAL_ERROR).
SELECT count() FROM t_05136_merge WHERE 3 = minus(materialize(materialize(65536)), k);
-- plus over the key.
SELECT count() FROM t_05136_merge WHERE 100003 = (k + materialize(3));
-- FINAL path.
SELECT DISTINCT count() FROM t_05136_merge FINAL WHERE (3 = minus(materialize(materialize(65536)), k)) AND notEmpty(v);

-- Correctness: PK pruning over the LowCardinality key must match the plain result.
SELECT count() FROM t_05136_merge WHERE (65536 - k) BETWEEN 3 AND 5003;
-- Liveness: a declined monotonic chain yields an unknown mask and a full scan, which would produce the
-- same counts as above, so the counts alone do not prove the chain ran. Assert pruning on the Merge
-- path this test is about (not the direct table): count read nodes whose `Granules: <read>/<total>`
-- line reports read < total. The next query is the full-scan control on the same path, which must
-- report 0; together they show the oracle can distinguish pruning from a full scan.
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge WHERE (65536 - k) BETWEEN 3 AND 5003)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge WHERE notEmpty(v))
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';

DROP TABLE t_05136_lc;
DROP TABLE t_05136_plain;
DROP TABLE t_05136_merge;

-- Second path to the same class of exception: the sparse primary-key analysis. When the key column is
-- NOT loaded in the in-memory index (dropped as a useless suffix) but is bounded by the part's
-- partition minmax, it is analysed as a constant coordinate whose type comes from the raw key type.
-- For the LowCardinality source that raw type is LowCardinality, but the monotonic function chain was
-- built against the stripped type, so the sparse KeyCondition::checkInHyperrectangle caller fed a
-- LowCardinality type into a chain built on the plain type. With a CAST wrapper (here the implicit
-- UInt8->Bool cast) the dictionary-unpack step is elided, and applyFunctionForField builds a
-- LowCardinality const column that the inner cast wrapper then rejects with a Bad cast LOGICAL_ERROR.
-- `applyMonotonicFunctionsChainToRange` seeds the chain with the recursively stripped key type, so a
-- caller that passes the raw key type does not diverge from what the chain was built against.
DROP TABLE IF EXISTS t_05136_lc2;
DROP TABLE IF EXISTS t_05136_merge2;

-- Leading key column `a` is unique, so the useless suffix key column `b` is dropped from the
-- in-memory index; `PARTITION BY b` gives `b` a partition-minmax bound (constant coordinate).
CREATE TABLE t_05136_lc2 (a UInt64, b LowCardinality(Bool))
    ENGINE = MergeTree ORDER BY (a, b) PARTITION BY b
    SETTINGS index_granularity = 1, allow_nullable_key = 1, add_minmax_index_for_numeric_columns = 0,
             primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.5, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_05136_lc2 SELECT number, number % 2 = 0 FROM numbers(1000);

-- Merge header declares the plain Bool type over the LowCardinality(Bool) source.
CREATE TABLE t_05136_merge2 (a UInt64, b Bool)
    ENGINE = Merge(currentDatabase(), 't_05136_lc2');

-- CAST wrapper over the LowCardinality key reached via the sparse constant-coordinate path
-- (previously a Bad cast LOGICAL_ERROR). `b < 7` holds for every row, so this statement cannot assert
-- pruning; the count is its oracle, because before the fix it threw a LOGICAL_ERROR exception.
-- `use_partition_minmax_for_primary_key_pruning` defaults to 1 and the runner does not randomize it;
-- pin it anyway so the constant-coordinate bound on `b` is guaranteed present.
SELECT count() FROM t_05136_merge2 WHERE b < toLowCardinality(toNullable(7))
    SETTINGS use_partition_minmax_for_primary_key_pruning = 1;

-- The count above stays correct even if the chain declines and yields an unknown mask, so assert the
-- sparse chain's pruning too. The two arms ask for different `b` values, so Min-Max and Partition
-- prune nothing and PrimaryKey pruning is left to the constant-coordinate bound on `b`: with the
-- bound the chain reads 52 of 1000 granules, and without it the leading-key-only 103. That is also
-- what a declined chain reads, so this line distinguishes both.
SELECT trimLeft(explain) FROM (
    EXPLAIN indexes = 1, actions = 0, pretty = 0
    SELECT count() FROM t_05136_merge2
    WHERE (a = 0 AND CAST(b, 'UInt8') = 1) OR (a >= 900 AND CAST(b, 'UInt8') = 0)
) WHERE explain LIKE '%Granules%' SETTINGS use_partition_minmax_for_primary_key_pruning = 1;

-- The same predicate executed, with the index and then without it, to pin that the pruning above
-- loses no rows. The query condition cache is keyed on the predicate and is consulted with every
-- index switch off, so pin it off on both (the runner randomizes it): a shared entry would let the
-- second count reuse the first one's mark ranges instead of measuring them independently.
SELECT count() FROM t_05136_merge2
    WHERE (a = 0 AND CAST(b, 'UInt8') = 1) OR (a >= 900 AND CAST(b, 'UInt8') = 0)
    SETTINGS use_query_condition_cache = 0;
SELECT count() FROM t_05136_merge2
    WHERE (a = 0 AND CAST(b, 'UInt8') = 1) OR (a >= 900 AND CAST(b, 'UInt8') = 0)
    SETTINGS use_primary_key = 0, use_partition_pruning = 0, use_skip_indexes = 0,
             use_query_condition_cache = 0;

DROP TABLE t_05136_lc2;
DROP TABLE t_05136_merge2;

-- Explicit-field path: a monotonic function chain whose intermediate function returns
-- LowCardinality. `applyMonotonicFunctionsChainToRange` propagates `current_type = result_type`,
-- so after `toLowCardinality(b)` the running type is LowCardinality again even though the caller
-- passed the recursively-stripped key type. On the partition-minmax constant-coordinate (explicit
-- field) path this reached `applyFunctionForField` with a LowCardinality `arg_type`, which built a
-- LowCardinality const column that the next function (a Bool CAST wrapper) then rejected with a Bad
-- cast LOGICAL_ERROR.
DROP TABLE IF EXISTS t_05136_lc3;
DROP TABLE IF EXISTS t_05136_merge3;
CREATE TABLE t_05136_lc3 (a UInt64, b LowCardinality(Bool))
    ENGINE = MergeTree ORDER BY (a, b) PARTITION BY b
    SETTINGS index_granularity = 1, allow_nullable_key = 1, add_minmax_index_for_numeric_columns = 0,
             primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.5, primary_key_max_suffix_bytes_to_keep_in_memory = 0;
INSERT INTO t_05136_lc3 SELECT number, number % 2 = 0 FROM numbers(1000);
CREATE TABLE t_05136_merge3 (a UInt64, b Bool)
    ENGINE = Merge(currentDatabase(), 't_05136_lc3');
SELECT count() FROM t_05136_merge3 WHERE toLowCardinality(b) > toNullable(toLowCardinality(false));

-- Opposite direction on the same path: the interior `toLowCardinality` makes the chain's running type
-- LowCardinality while the key type is plain, so normalizing anything past the chain's seed here would
-- hand the outer cast wrapper a plain column and fail (ColumnVector<char8_t> to ColumnLowCardinality).
SELECT count() FROM t_05136_merge3 WHERE CAST(toLowCardinality(b), 'UInt64') > 0;
SELECT count() FROM t_05136_merge3 WHERE CAST(CAST(b, 'LowCardinality(UInt8)'), 'UInt64') > 0;
-- Both counts above are also what a declined chain would return, so assert that these two explicit-field
-- directions really prune (each reads one of the two partitions), with the full-scan control last.
-- The `toLowCardinality(b) > ...` case above is deliberately not asserted: it legitimately reads
-- everything, because `b` is bounded by the partition minmax in both partitions.
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge3
          WHERE CAST(toLowCardinality(b), 'UInt64') > 0)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge3
          WHERE CAST(CAST(b, 'LowCardinality(UInt8)'), 'UInt64') > 0)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge3 WHERE a >= 0)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';

DROP TABLE t_05136_lc3;
DROP TABLE t_05136_merge3;

-- Same chain shape on the cached-column path (block-backed FieldRefs rather than explicit fields):
-- normal WHERE pruning reaches `applyFunction`'s cache-miss branch, where only the chain's input is
-- normalized, so each interior link keeps the representation it was resolved against.
DROP TABLE IF EXISTS t_05136_lc4;
DROP TABLE IF EXISTS t_05136_merge4;
CREATE TABLE t_05136_lc4 (k LowCardinality(UInt16), v String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 8192, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_05136_lc4 SELECT number % 60000, toString(number) FROM numbers(100000);
CREATE TABLE t_05136_merge4 (k UInt16, v String) ENGINE = Merge(currentDatabase(), 't_05136_lc4');
SELECT count() FROM t_05136_merge4 WHERE CAST(CAST(k, 'LowCardinality(UInt16)'), 'UInt64') > 100;
-- The count above is also what a declined chain would return, so assert this cached path really
-- prunes, once through each primary-key analysis implementation, with the full-scan control on the
-- same table last (must report 0). The chain reaches `applyFunction` either way, because both
-- implementations build block-backed `FieldRef`s from the in-memory index.
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge4
          WHERE CAST(CAST(k, 'LowCardinality(UInt16)'), 'UInt64') > 59000)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge4
          WHERE CAST(CAST(k, 'LowCardinality(UInt16)'), 'UInt64') > 59000
          SETTINGS use_lightweight_primary_key_index_analysis = 0)
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';
SELECT countIf(extract(explain, 'Granules: ([0-9]+)/[0-9]+')::UInt64
               < extract(explain, 'Granules: [0-9]+/([0-9]+)')::UInt64)
    FROM (EXPLAIN indexes = 1 SELECT count() FROM t_05136_merge4 WHERE notEmpty(v))
    WHERE extract(explain, 'Granules: ([0-9]+)/[0-9]+') != '';

DROP TABLE t_05136_lc4;
DROP TABLE t_05136_merge4;
