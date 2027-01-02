DROP TABLE IF EXISTS t_enum_bf_number;

CREATE TABLE t_enum_bf_number
(
    id UInt32,
    x Enum8('a' = 1, 'b' = 2),
    arr Array(Enum8('a' = 1, 'b' = 2)),
    m Map(Enum16('a' = -300, 'b' = 300), UInt8),
    INDEX ix x TYPE bloom_filter GRANULARITY 1,
    INDEX iarr arr TYPE bloom_filter GRANULARITY 1,
    INDEX ikeys mapKeys(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_enum_bf_number VALUES (0, 'a', ['a'], map('a', 1)), (1, 'b', ['b'], map('b', 2));

SET use_skip_indexes = 1;

-- Declared integers can still use the index.
SELECT count() FROM t_enum_bf_number WHERE x = 2 SETTINGS force_data_skipping_indices = 'ix';
SELECT count() FROM t_enum_bf_number WHERE x = 5;
SELECT count() FROM t_enum_bf_number WHERE x = 1.0;
SELECT count() FROM t_enum_bf_number WHERE has(arr, 5);
SELECT count() FROM t_enum_bf_number WHERE NOT has(arr, toNullable(5));
SELECT count() FROM t_enum_bf_number WHERE hasAny(arr, [1, 5]);
SELECT count() FROM t_enum_bf_number WHERE hasAll(arr, [1, 5]);
SELECT count() FROM t_enum_bf_number WHERE has([2, 5], x);
SELECT count() FROM t_enum_bf_number WHERE mapContainsKey(m, 5);
SELECT count() FROM t_enum_bf_number ARRAY JOIN arr AS elem WHERE elem = 5;

DROP TABLE t_enum_bf_number;
