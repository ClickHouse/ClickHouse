-- The indexed column is the needle, not the collection whose elements are searched.
DROP TABLE IF EXISTS bf_nested_constant;
CREATE TABLE bf_nested_constant
(
    id UInt32,
    tags Array(String),
    nums Array(UInt8),
    m Map(String, UInt8),
    INDEX bf_tags tags TYPE bloom_filter GRANULARITY 1,
    INDEX bf_nums nums TYPE bloom_filter GRANULARITY 1,
    INDEX bf_keys mapKeys(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO bf_nested_constant VALUES
    (1, ['a'], [1], {'a': 1}),
    (2, ['b'], [2], {'b': 2}),
    (3, ['a', 'b'], [1, 2], {'a': 1, 'b': 2}),
    (4, [], [], {});

SET use_skip_indexes = 1;
SELECT arraySort(groupArray(id)) FROM bf_nested_constant WHERE has([['a'], []], tags);
SELECT arraySort(groupArray(id)) FROM bf_nested_constant WHERE has([map('a', 1)], m);
SELECT arraySort(groupArray(id)) FROM bf_nested_constant WHERE has([[1], [1, 2]], nums);

DROP TABLE bf_nested_constant;
