-- A sorting with `LIMIT` keeps a threshold row from the blocks it has sorted and compares every next block with it,
-- to drop the rows that cannot be in the result (`PartialSortingTransform`). The threshold is a row of a full column.
-- A sparse column is compared with it by its values only, without a conversion of the block to a full column.
-- The results must be the same as for a table with the same data in full columns.

DROP TABLE IF EXISTS t_threshold_sparse;
DROP TABLE IF EXISTS t_threshold_full;

CREATE TABLE t_threshold_sparse (id UInt64, s String, n UInt64, f Float64, x Nullable(Int32))
ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.3,
    nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types';

CREATE TABLE t_threshold_full (id UInt64, s String, n UInt64, f Float64, x Nullable(Int32))
ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 1, nullable_serialization_version = 'basic';

-- More than a half of the rows of every column have the default value, and the other values are on both sides of it.
-- The rows with the default value are not periodic, because the share of them in a block may be estimated
-- from every N-th row (`compute_exact_num_defaults_for_sparse_columns`). The default value of the `Nullable` column
-- is `NULL`, and it is sparse only with `nullable_serialization_version = 'allow_sparse'`, which is in effect only
-- with `serialization_info_version = 'with_types'`.
INSERT INTO t_threshold_sparse SELECT
    number,
    if(cityHash64(number, 10) % 5 < 2, toString(cityHash64(number) % 1000), ''),
    if(cityHash64(number, 11) % 7 < 3, cityHash64(number, 1) % 1000, 0),
    multiIf(cityHash64(number, 12) % 13 < 6, toFloat64(cityHash64(number, 2) % 1000) - 500, number % 1001 = 7, nan, 0),
    if(cityHash64(number, 13) % 9 < 4, toInt32(cityHash64(number, 3) % 1000) - 500, NULL)
FROM numbers(200000);

INSERT INTO t_threshold_full SELECT * FROM t_threshold_sparse;

SELECT DISTINCT table, column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('t_threshold_sparse', 't_threshold_full') AND active AND column IN ('s', 'n', 'f', 'x')
ORDER BY ALL;

-- One stream of blocks of 8192 rows, each with more rows than `LIMIT`, so every block after the first is compared
-- with the threshold. `use_top_k_dynamic_filtering` would filter by the threshold while reading instead.
SET max_threads = 1, max_block_size = 8192, use_top_k_dynamic_filtering = 0, optimize_read_in_order = 0;
SET enable_parallel_replicas = 0;

-- With `LIMIT 1600` the threshold is one of the values that are not the default one, with `LIMIT 4000` it is the
-- default value in most of the queries: a block has more rows with the default value than `LIMIT 1600` and fewer rows
-- with other values than `LIMIT 4000`.
SELECT 's asc, 1600', (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_sparse ORDER BY s LIMIT 1600))
    = (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_full ORDER BY s LIMIT 1600));
SELECT 's desc, 1600', (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_sparse ORDER BY s DESC LIMIT 1600))
    = (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_full ORDER BY s DESC LIMIT 1600));
SELECT 'n asc, 1600', (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_sparse ORDER BY n LIMIT 1600))
    = (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_full ORDER BY n LIMIT 1600));
SELECT 'n desc, 1600', (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_sparse ORDER BY n DESC LIMIT 1600))
    = (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_full ORDER BY n DESC LIMIT 1600));
SELECT 'f asc, 1600', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f LIMIT 1600))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f LIMIT 1600));
SELECT 'f desc, 1600', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f DESC LIMIT 1600))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f DESC LIMIT 1600));
SELECT 'f asc nulls first, 1600', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f ASC NULLS FIRST LIMIT 1600))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f ASC NULLS FIRST LIMIT 1600));
SELECT 'x asc, 1600', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x LIMIT 1600))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x LIMIT 1600));
SELECT 'x desc, 1600', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x DESC LIMIT 1600))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x DESC LIMIT 1600));
SELECT 's asc, 4000', (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_sparse ORDER BY s LIMIT 4000))
    = (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_full ORDER BY s LIMIT 4000));
SELECT 's desc, 4000', (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_sparse ORDER BY s DESC LIMIT 4000))
    = (SELECT cityHash64(groupArray(s)) FROM (SELECT s FROM t_threshold_full ORDER BY s DESC LIMIT 4000));
SELECT 'n asc, 4000', (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_sparse ORDER BY n LIMIT 4000))
    = (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_full ORDER BY n LIMIT 4000));
SELECT 'n desc, 4000', (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_sparse ORDER BY n DESC LIMIT 4000))
    = (SELECT cityHash64(groupArray(n)) FROM (SELECT n FROM t_threshold_full ORDER BY n DESC LIMIT 4000));
SELECT 'f asc, 4000', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f LIMIT 4000))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f LIMIT 4000));
SELECT 'f desc, 4000', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f DESC LIMIT 4000))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f DESC LIMIT 4000));
SELECT 'f asc nulls first, 4000', (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_sparse ORDER BY f ASC NULLS FIRST LIMIT 4000))
    = (SELECT cityHash64(groupArray(f)) FROM (SELECT f FROM t_threshold_full ORDER BY f ASC NULLS FIRST LIMIT 4000));
SELECT 'x asc, 4000', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x LIMIT 4000))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x LIMIT 4000));
SELECT 'x desc, 4000', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x DESC LIMIT 4000))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x DESC LIMIT 4000));

-- `NULL` first: the first block has fewer of them than `LIMIT 5000`, so the threshold is a value, and the result is
-- made of the `NULL` of the next blocks, which must not be dropped.
SELECT 'x asc nulls first, 5000', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x ASC NULLS FIRST LIMIT 5000))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x ASC NULLS FIRST LIMIT 5000));
SELECT 'x desc nulls first, 5000', (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_sparse ORDER BY x DESC NULLS FIRST LIMIT 5000))
    = (SELECT cityHash64(groupArray(ifNull(x, -1000))) FROM (SELECT x FROM t_threshold_full ORDER BY x DESC NULLS FIRST LIMIT 5000));

-- Several sort columns are compared row by row, with a conversion to full columns.
SELECT 's desc, n', (SELECT cityHash64(groupArray((s, n))) FROM (SELECT s, n FROM t_threshold_sparse ORDER BY s DESC, n LIMIT 1600))
    = (SELECT cityHash64(groupArray((s, n))) FROM (SELECT s, n FROM t_threshold_full ORDER BY s DESC, n LIMIT 1600));

-- The values themselves, for some of the queries.
SELECT s FROM t_threshold_sparse ORDER BY s DESC LIMIT 1595, 5;
SELECT f FROM t_threshold_sparse ORDER BY f LIMIT 3995, 5;
SELECT x FROM t_threshold_sparse ORDER BY x DESC LIMIT 1595, 5;
SELECT countIf(x IS NULL), countIf(x IS NOT NULL) FROM (SELECT x FROM t_threshold_sparse ORDER BY x ASC NULLS FIRST LIMIT 5000);

DROP TABLE t_threshold_sparse;
DROP TABLE t_threshold_full;
