-- Dictionary lookup strips FixedString padding, while has(map, key) compares the raw bytes.
SET use_query_condition_cache = 0;
DROP TABLE IF EXISTS t_text_lc_padded;

CREATE TABLE t_text_lc_padded
(
    id UInt32,
    a Array(LowCardinality(String)),
    m Map(LowCardinality(String), LowCardinality(String)),
    INDEX ia a TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX ik mapKeys(m) TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX iv mapValues(m) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_text_lc_padded VALUES (0, ['K1'], {'K1': 'K1'}), (1, ['K1\0'], {'K1\0': 'K1\0'}), (2, ['X'], {'X': 'X'});

SET use_skip_indexes = 0;
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(a, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsKey(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsValue(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(m, toFixedString('K1', 3));

SET use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(a, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsKey(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsValue(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(m, toFixedString('K1', 3));

SET query_plan_direct_read_from_text_index = 1;
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(a, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsKey(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE mapContainsValue(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(m, toFixedString('K1', 3));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(a, (SELECT toFixedString('K1', 3)));
SELECT arraySort(groupArray(id)) FROM t_text_lc_padded WHERE has(a, 'K1\0');

DROP TABLE t_text_lc_padded;
