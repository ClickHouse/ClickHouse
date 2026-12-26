-- Random settings limits: aggregation_in_order_max_block_bytes=(1048576, None)
-- The nullable variant of 04537_aggregation_in_order_serialized_keys with `enable_fixed_and_packed_string_keys_in_aggregation = 0`,
-- where the key `Nullable(String), Nullable(UInt64)` takes `nullable_prealloc_serialized`, which aggregation in order downgrades to
-- `nullable_serialized` on the per-run path. Without the downgrade the query is quadratic in the block size and exceeds
-- `max_execution_time`. By default the key takes `keys128_packed_string`, which 04537 covers.

DROP TABLE IF EXISTS t_agg_in_order_serialized_null_off;
CREATE TABLE t_agg_in_order_serialized_null_off (s Nullable(String), n Nullable(UInt64))
    ENGINE = MergeTree ORDER BY s SETTINGS allow_nullable_key = 1;

INSERT INTO t_agg_in_order_serialized_null_off
    SELECT if(number % 100 = 0, NULL, toString(number)),
           if(number % 100 = 1, NULL, number)
    FROM numbers(300000);

SET enable_fixed_and_packed_string_keys_in_aggregation = 0;

SELECT count() FROM (SELECT s, n FROM t_agg_in_order_serialized_null_off GROUP BY s, n)
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1,
         max_threads = 1, max_block_size = 16384, max_execution_time = 120;

SELECT
(
    SELECT sum(cityHash64(s, n, c)) FROM
    (
        SELECT s, n, count() AS c FROM t_agg_in_order_serialized_null_off GROUP BY s, n
        SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1,
                 max_threads = 1, max_block_size = 16384
    )
)
=
(
    SELECT sum(cityHash64(s, n, c)) FROM
    (
        SELECT s, n, count() AS c FROM t_agg_in_order_serialized_null_off GROUP BY s, n
        SETTINGS optimize_aggregation_in_order = 0, optimize_read_in_order = 0
    )
);

DROP TABLE t_agg_in_order_serialized_null_off;
