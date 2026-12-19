-- A comparison of a `Decimal` column with an integer constant that does not fit into the `Decimal` throws
-- `DECIMAL_OVERFLOW`. The query condition cache must not hide it with the entries of a variant of the
-- condition with another constant.

SET use_query_condition_cache = 1, use_query_condition_cache_for_changing_bounds = 1, decimal_check_overflow = 1,
    use_primary_key = 0, use_skip_indexes = 0;

DROP TABLE IF EXISTS decimal_checked;
CREATE TABLE decimal_checked (id UInt64, amount Decimal32(2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO decimal_checked VALUES (0, 0);

SELECT count() FROM decimal_checked PREWHERE amount > 20000000;
SELECT count() FROM decimal_checked PREWHERE amount > 3000000000; -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM decimal_checked PREWHERE amount > 3000000000 SETTINGS use_query_condition_cache_for_changing_bounds = 0; -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM decimal_checked PREWHERE amount > 3000000000 SETTINGS use_query_condition_cache = 0; -- { serverError DECIMAL_OVERFLOW }

-- A constant that fits is still a bound, and a variant with it reuses the entries of the earlier one.
SELECT count() FROM decimal_checked PREWHERE amount > 20000001;

DROP TABLE decimal_checked;

-- The same for `Dynamic` and `Variant` values holding a `Decimal32`: their comparison dispatches to the
-- comparison of the `Decimal` at execution time.
DROP TABLE IF EXISTS dynamic_checked;
CREATE TABLE dynamic_checked (id UInt64, amount Dynamic) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO dynamic_checked SELECT 0, toDecimal32(0, 2);

SELECT count() FROM dynamic_checked PREWHERE amount > 20000000;
SELECT count() FROM dynamic_checked PREWHERE amount > 3000000000; -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM dynamic_checked PREWHERE amount > 3000000000 SETTINGS use_query_condition_cache_for_changing_bounds = 0; -- { serverError DECIMAL_OVERFLOW }

DROP TABLE dynamic_checked;

DROP TABLE IF EXISTS variant_checked;
CREATE TABLE variant_checked (id UInt64, amount Variant(Decimal32(2), String)) ENGINE = MergeTree ORDER BY id SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO variant_checked SELECT 0, toDecimal32(0, 2);

SELECT count() FROM variant_checked PREWHERE amount > 20000000;
SELECT count() FROM variant_checked PREWHERE amount > 3000000000; -- { serverError DECIMAL_OVERFLOW }
SELECT count() FROM variant_checked PREWHERE amount > 3000000000 SETTINGS use_query_condition_cache_for_changing_bounds = 0; -- { serverError DECIMAL_OVERFLOW }

DROP TABLE variant_checked;
