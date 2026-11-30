-- Disable force_primary_key_reverse_order: the number of rows read with `indexHint` depends on the physical row layout of an ascending key
SET force_primary_key_reverse_order = 0;

SELECT '--- Test 1: Int32 column used as boolean condition in WHERE';

DROP TABLE IF EXISTS test_bool_index;

CREATE TABLE test_bool_index (id Int32, value String)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8192;

INSERT INTO test_bool_index SELECT number, toString(number) FROM numbers(1000);

SELECT count() FROM test_bool_index WHERE id SETTINGS force_primary_key = 1, optimize_use_projections = 0;

DROP TABLE test_bool_index;

SELECT '--- Test 2: Float column used as boolean condition in WHERE';

DROP TABLE IF EXISTS test_bool_float;

CREATE TABLE test_bool_float (x Float64, y String)
ENGINE = MergeTree
ORDER BY x
SETTINGS index_granularity = 8192;

INSERT INTO test_bool_float VALUES (0, 'zero'), (1.5, 'positive'), (-2.5, 'negative');

SELECT x FROM test_bool_float WHERE x ORDER BY y SETTINGS force_primary_key = 1;

DROP TABLE test_bool_float;

SELECT '--- Test 3: Nullable column used as boolean condition in WHERE';

DROP TABLE IF EXISTS test_bool_nullable;

CREATE TABLE test_bool_nullable (id Nullable(Int32), value String)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8192, allow_nullable_key = 1;

INSERT INTO test_bool_nullable VALUES (NULL, 'null'), (0, 'zero'), (1, 'one'), (2, 'two');

-- A bare `Nullable` key is intentionally left out of the index optimization (it would otherwise
-- over-count NULL-only granules in the exact-count path, see #89222 and
-- 04490_where_field_nullable_key_exact_count), so it must not use `force_primary_key` here: the
-- query falls back to a full scan and filter, which is still correct.
SELECT id, value FROM test_bool_nullable WHERE id ORDER BY value;

DROP TABLE test_bool_nullable;

SELECT '--- Test 4: Bool column used as boolean condition in WHERE';

DROP TABLE IF EXISTS test_bool_flag;

CREATE TABLE test_bool_flag (flag Bool, value String)
ENGINE = MergeTree
ORDER BY flag
SETTINGS index_granularity = 8192;

INSERT INTO test_bool_flag VALUES (false, 'no'), (true, 'yes');

SELECT value FROM test_bool_flag WHERE flag ORDER BY value SETTINGS force_primary_key = 1;

DROP TABLE test_bool_flag;

SELECT '--- Test 5: WHERE NOT id (negated bare column)';

DROP TABLE IF EXISTS test_not_id;

CREATE TABLE test_not_id (id Int32, value String)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8192;

INSERT INTO test_not_id SELECT number, toString(number) FROM numbers(1000);

SELECT id, value FROM test_not_id WHERE NOT id SETTINGS force_primary_key = 1;

DROP TABLE test_not_id;

SELECT '--- Test 6: Minmax skip index with bare column';

DROP TABLE IF EXISTS test_minmax_skip;

CREATE TABLE test_minmax_skip (id Int32, value String, INDEX id_minmax id TYPE minmax GRANULARITY 1)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 8192;

INSERT INTO test_minmax_skip VALUES (0, 'zero'), (1, 'one'), (2, 'two');

SELECT id, value FROM test_minmax_skip WHERE id SETTINGS force_data_skipping_indices = 'id_minmax';

DROP TABLE test_minmax_skip;

SELECT '--- Test 7: PREWHERE with bare column';

DROP TABLE IF EXISTS test_prewhere;

CREATE TABLE test_prewhere (id Int32, value String)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8192;

INSERT INTO test_prewhere SELECT number, toString(number) FROM numbers(1000);

SELECT count() FROM test_prewhere PREWHERE id SETTINGS force_primary_key = 1, optimize_use_projections = 0;

DROP TABLE test_prewhere;

SELECT '--- Test 8: indexHint with bare column';

DROP TABLE IF EXISTS test_indexhint;

CREATE TABLE test_indexhint (id Int32)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, add_minmax_index_for_numeric_columns = 0;

-- 16 leading zeros (two full granules whose marks are both 0) followed by 8 non-zero ids.
-- `RPNBuilder` descends into `indexHint`, so `indexHint(id)` is recognized exactly like
-- `indexHint(id != 0)`: the first all-zero granule is pruned. `indexHint` does not filter
-- rows itself, so the count equals the rows in the non-pruned granules (16 of 24). Both
-- forms must produce the same count, proving the bare column is handled as `id != 0`.
INSERT INTO test_indexhint SELECT if(number < 16, 0, number) FROM numbers(24);

SELECT count() FROM test_indexhint WHERE indexHint(id) SETTINGS optimize_use_projections = 0;
SELECT count() FROM test_indexhint WHERE indexHint(id != 0) SETTINGS optimize_use_projections = 0;

DROP TABLE test_indexhint;

SELECT '--- Test 9: a bare key column whose type has no boolean reading';

DROP TABLE IF EXISTS test_indexhint_no_bool;

SET allow_suspicious_low_cardinality_types = 1;

-- Same layout as Test 8. A wide integer, a `BFloat16` and their `LowCardinality` forms are
-- rejected as a filter (`02473_prewhere_with_bigint`), so no row-level predicate corresponds to
-- a granule skipped for one of them: the hint must state nothing and every row must be read.
-- `n` is the control: it has a boolean reading, so its granule is still pruned.
CREATE TABLE test_indexhint_no_bool
(
    w UInt256,
    b BFloat16,
    lw LowCardinality(UInt256),
    n UInt64,
    INDEX b_minmax  b  TYPE minmax GRANULARITY 1,
    INDEX lw_minmax lw TYPE minmax GRANULARITY 1,
    INDEX n_minmax  n  TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY w
SETTINGS index_granularity = 8;

INSERT INTO test_indexhint_no_bool
SELECT if(number < 16, 0, number), if(number < 16, 0, number),
       if(number < 16, 0, number), if(number < 16, 0, number) FROM numbers(24);

SELECT count() FROM test_indexhint_no_bool WHERE indexHint(w)  SETTINGS optimize_use_projections = 0;
SELECT count() FROM test_indexhint_no_bool WHERE indexHint(b)  SETTINGS optimize_use_projections = 0;
SELECT count() FROM test_indexhint_no_bool WHERE indexHint(lw) SETTINGS optimize_use_projections = 0;
SELECT count() FROM test_indexhint_no_bool WHERE indexHint(n)  SETTINGS optimize_use_projections = 0;

DROP TABLE test_indexhint_no_bool;

SELECT '--- Test 10: partition pruning by a bare key column with no boolean reading';

DROP TABLE IF EXISTS test_indexhint_no_bool_part;

CREATE TABLE test_indexhint_no_bool_part (w UInt256, id UInt32)
ENGINE = MergeTree PARTITION BY w ORDER BY id SETTINGS index_granularity = 8;

INSERT INTO test_indexhint_no_bool_part SELECT intDiv(number, 8) % 2, number FROM numbers(16);

SELECT count() FROM test_indexhint_no_bool_part WHERE indexHint(w) SETTINGS optimize_use_projections = 0;

DROP TABLE test_indexhint_no_bool_part;
